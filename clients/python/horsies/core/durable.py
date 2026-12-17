"""Durable function wire helpers, body wrappers, and suspend control flow."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import hashlib
import uuid
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal, assert_never, cast

import horsies._core as _core
from horsies._catalog import wire_context as wc
from horsies._catalog.defaults import CLUSTER_STORED_VALUE_LIMIT_BYTES
from horsies._results import (
    CallName,
    CancelRefusedTaskRunning,
    CommandNotAllowedInState,
    CommandOnOwnRun,
    Err,
    GraphRunRefusesEndRequest,
    HorsiesDefect,
    InvalidCall,
    KeyConflict,
    KeyRunEndedInsideWindow,
    KeyRunEndedKeyKeptForever,
    KeyRunEnding,
    NamedTarget,
    NameKind,
    NewSegmentWithOpenSteps,
    NotQuarantined,
    Ok,
    QuarantineNotCurrent,
    RefusalCode,
    RefusalSubject,
    RunAlreadyEnded,
    RunDroppedByRetention,
    RunEndKind,
    RunLimitFull,
    RunNotFound,
    RunNotFoundMayStillCommit,
    RunOfAnotherDefinition,
    SignalBufferFull,
    SignalDedupKeyConflict,
    SignalRefusedWorkflowRunEnding,
    TaskRunIsStepOfWorkflowRun,
    ValueErased,
    VersionMoveChangesRunLimit,
    VersionMoveDropsBufferedSignal,
    VersionMoveOfGraphRun,
    WaitTargetRunsInsideWakeUp,
)
from horsies._runs import (
    ChangeToken,
    ChildStepReleased,
    CommandAlreadyInTargetState,
    CommandCommitted,
    DeadlineCause,
    DeadlinePassed,
    EndRequestRecorded,
    NotPublishedYet,
    Origin,
    QuarantineId,
    ReplyNotComing,
    ReplyNotComingCause,
    Seen,
    Sent,
    SignalAwaitingReply,
    SignalDelivery,
    SignalSent,
    Started,
    TaskRunId,
    TaskRunRef,
    VersionMoveRecorded,
    WorkflowRunId,
    WorkflowRunRef,
    WorkflowRunStateCode,
)
from horsies.core.codec import (
    SIGNAL_NAME_ATTR,
    decode_bytes,
    cancelled_or_deadline_passed,
    decode_error_outcome,
    encode_value,
    extract_declared_error_payload,
    extract_signal_reply_type,
    is_never_type,
    require_ended_at,
)
from horsies.core.events_conv import decode_origin_dict
from horsies.core.wire_reads import decode_task_state_record, decode_wf_state_record, required_dedup_digest

if TYPE_CHECKING:
    from horsies._app import CodecRole, CodecRoot, ValueCodec
    from horsies._context import (
        ChildAtParentEnd,
        NewSegment,
        WaitMember,
        _SignalArrival,
    )
    from horsies._definitions import (
        DatabaseStepTask,
        Deadline,
        DurableFunction,
        EndHook,
        KeyedRunLimit,
        Once,
        PublishedValue,
        Queue,
        Retention,
        RunLimit,
        Signal,
        Task,
        Workflow,
    )

def encode_ctx_retention[D, F](ret: Retention | None, days_cls: type[D], forever_cls: type[F]) -> D | F:
    """Encode a `Retention` into a generated context-wire retention union."""
    if ret is None:
        return cast('D', cast('Any', days_cls)(days=30))
    if ret._days is None:
        return forever_cls()
    return cast('D', cast('Any', days_cls)(days=ret._days))


def decode_ctx_retention(wire: Any) -> Retention:
    """Decode a generated context-wire retention union into `Retention`."""
    from horsies._definitions import Retention

    days = getattr(wire, 'days', None)
    if days is None:
        return Retention.forever()
    return Retention.days(int(days))


def retention_of_ref(ref: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any]) -> Retention | None:
    """Return the declared or explicit `Retention` for a typed run ref, or `None` for `of_id` refs."""
    if ref._retention is not None:
        return ref._retention
    defn = ref._definition
    if defn is not None:
        return cast('Retention | None', getattr(defn, '_retention', None))
    return None


class _HorsiesSuspend(BaseException):
    """Internal control-flow signal raised when a durable wake-up suspends or stops.

    Inherits from `BaseException` (not `Exception`) so user `except Exception:` blocks
    do not swallow suspension; `horsies check` flags bare `except:` / `except BaseException:`.
    """


def _limit_key_bytes(run_limit: RunLimit | KeyedRunLimit | None, input_val: object) -> bytes | None:
    from horsies._definitions import KeyedRunLimit

    if isinstance(run_limit, KeyedRunLimit) and run_limit._scope == 'INPUT_FIELD' and run_limit._key_fn is not None:
        return str(run_limit._key_fn(input_val)).encode('utf-8')
    return None


def _limit_key_digest(text: bytes) -> uuid.UUID:
    digest = hashlib.sha256(text).digest()[:16]
    return uuid.UUID(bytes=digest)


def _subject(call: CallName, target: TaskRunId | WorkflowRunId | NamedTarget | None = None) -> RefusalSubject:
    return RefusalSubject(call=call, target=target)


def _make_invalid(call: CallName, code: str, field: str, detail: str) -> InvalidCall:
    try:
        enum_code = RefusalCode(code)
    except ValueError:
        enum_code = RefusalCode.INPUT_REFUSED
    return InvalidCall(code=cast('Any', enum_code), field=field, subject=_subject(call), detail=detail)


def _handle_unanswered(
    meta: bytes,
    _values: bytes,
    *,
    call: CallName,
    allow_invalid_call: bool = False,
    allow_new_segment_refusal: bool = False,
) -> InvalidCall | NewSegmentWithOpenSteps:
    unans = wc.decode_ctx_unanswered(meta)
    match unans:
        case wc.CtxUnansweredReplySuspended() | wc.CtxUnansweredReplyStopped():
            raise _HorsiesSuspend()
        case wc.CtxUnansweredReplyDefect(subject=subj, cause=cause):
            raise HorsiesDefect(subj, cause)
        case wc.CtxUnansweredReplyFailed(error=err):
            match err:
                case wc.CtxUnansweredReplyFailedErrorInvalidCall(detail=detail, code=code, field=field):
                    if allow_invalid_call:
                        return _make_invalid(call, code, field, detail)
                    raise HorsiesDefect(f'ctx.{call.value}', f'{code} ({field}): {detail}')
                case wc.CtxUnansweredReplyFailedErrorNewSegment(detail=detail, refusal=ref):
                    if allow_new_segment_refusal and isinstance(
                        ref, wc.CtxUnansweredReplyFailedErrorNewSegmentRefusalNewSegmentWithOpenSteps
                    ):
                        return NewSegmentWithOpenSteps(
                            open_steps=ref.open_steps,
                            subject=_subject(call),
                            detail=detail,
                        )
                    raise _HorsiesSuspend()
                case _:
                    raise _HorsiesSuspend()
        case _:
            assert_never(unans)


def encode_step_deadline(deadline: Deadline | None) -> wc.CtxRunStepReqDeadline | None:
    if deadline is None:
        return None
    scope: Literal['BEFORE_FIRST_ATTEMPT', 'BEFORE_EVERY_ATTEMPT'] = (
        'BEFORE_FIRST_ATTEMPT' if deadline._scope == 'FIRST_ATTEMPT' else 'BEFORE_EVERY_ATTEMPT'
    )
    if isinstance(deadline._start_by, timedelta):
        return wc.CtxRunStepReqDeadlineAfterDue(duration=deadline._start_by, scope=scope)
    return wc.CtxRunStepReqDeadlineAt(instant=deadline._start_by, scope=scope)


def encode_start_step_deadline(deadline: Deadline | None) -> wc.CtxStartStepReqDeadline | None:
    if deadline is None:
        return None
    scope: Literal['BEFORE_FIRST_ATTEMPT', 'BEFORE_EVERY_ATTEMPT'] = (
        'BEFORE_FIRST_ATTEMPT' if deadline._scope == 'FIRST_ATTEMPT' else 'BEFORE_EVERY_ATTEMPT'
    )
    if isinstance(deadline._start_by, timedelta):
        return wc.CtxStartStepReqDeadlineAfterDue(duration=deadline._start_by, scope=scope)
    return wc.CtxStartStepReqDeadlineAt(instant=deadline._start_by, scope=scope)


def _encode_hooks_for(
    hooks: Sequence[EndHook],
    task_cls: type[Any],
    wf_cls: type[Any],
    after_cls: type[Any],
    no_dl_cls: type[Any],
) -> list[Any]:
    out: list[Any] = []
    for hook in hooks:
        if hook._kind == 'TASK':
            dl = no_dl_cls() if hook._deadline is None else after_cls(length=hook._deadline)
            out.append(task_cls(task_name=hook._target.name, deadline=dl))
        else:
            out.append(wf_cls(workflow_name=hook._target.name, version=getattr(hook._target, 'version', 1)))
    return out


def decode_step_outcome_fields(
    ans: wc.CtxRunStepAns | wc.CtxAwaitStepAns | wc.CtxRunInlineStepAns | wc.CtxRunDatabaseStepAns | wc.CtxRunChildAns,
    *,
    ok_type: object,
    error_map: Mapping[str, type],
) -> Any:
    if isinstance(
        ans,
        (
            wc.CtxRunStepAnsSucceeded,
            wc.CtxAwaitStepAnsSucceeded,
            wc.CtxRunInlineStepAnsSucceeded,
            wc.CtxRunDatabaseStepAnsSucceeded,
            wc.CtxRunChildAnsSucceeded,
        ),
    ):
        return Ok(decode_bytes(ans.output, ok_type, error_map=error_map))
    if isinstance(
        ans,
        (
            wc.CtxRunStepAnsFailed,
            wc.CtxAwaitStepAnsFailed,
            wc.CtxRunInlineStepAnsFailed,
            wc.CtxRunDatabaseStepAnsFailed,
            wc.CtxRunChildAnsFailed,
        ),
    ):
        return _decode_failed_step_outcome(
            ans.error_code, ans.error_message, ans.error_data, ans.ended_at, ans.deadline_cause, error_map
        )
    if isinstance(
        ans,
        (
            wc.CtxRunStepAnsCancelled,
            wc.CtxAwaitStepAnsCancelled,
            wc.CtxRunInlineStepAnsCancelled,
            wc.CtxRunDatabaseStepAnsCancelled,
            wc.CtxRunChildAnsCancelled,
        ),
    ):
        return cancelled_or_deadline_passed(
            'ctx.step_outcome',
            ended_at=ans.ended_at,
            cancel_cause=ans.cancel_cause,
            deadline_cause=ans.deadline_cause,
        )
    return ChildStepReleased(child=WorkflowRunId._from_uuid(ans.child_run), released_at=ans.released_at)


def _decode_failed_step_outcome(
    error_code: str,
    error_message: str | None,
    error_data: bytes | None,
    ended_at: datetime | None,
    deadline_cause: str | None,
    error_map: Mapping[str, type],
) -> Any:
    if deadline_cause is not None:
        return DeadlinePassed(
            cause=DeadlineCause(deadline_cause), ended_at=require_ended_at(ended_at, 'ctx.step_outcome', error_code)
        )
    return decode_error_outcome(error_code, error_message, error_data, error_map, ended_at=ended_at)


def _decode_wait_step_outcome(
    outcome: wc.CtxWaitFirstAnsStepEndedOutcome | wc.CtxWaitAllAnsAllEndedMembersItemStepOutcome,
    *,
    ok_type: object,
    error_map: Mapping[str, type],
) -> Any:
    if isinstance(outcome, (wc.CtxWaitFirstAnsStepEndedOutcomeSucceeded, wc.CtxWaitAllAnsAllEndedMembersItemStepOutcomeSucceeded)):
        return Ok(decode_bytes(outcome.output, ok_type, error_map=error_map))
    if isinstance(outcome, (wc.CtxWaitFirstAnsStepEndedOutcomeFailed, wc.CtxWaitAllAnsAllEndedMembersItemStepOutcomeFailed)):
        return _decode_failed_step_outcome(
            outcome.error_code,
            outcome.error_message,
            outcome.error_data,
            outcome.ended_at,
            outcome.deadline_cause,
            error_map,
        )
    if isinstance(outcome, (wc.CtxWaitFirstAnsStepEndedOutcomeCancelled, wc.CtxWaitAllAnsAllEndedMembersItemStepOutcomeCancelled)):
        return cancelled_or_deadline_passed(
            'ctx.wait_step_outcome',
            ended_at=outcome.ended_at,
            cancel_cause=outcome.cancel_cause,
            deadline_cause=outcome.deadline_cause,
        )
    return ChildStepReleased(child=WorkflowRunId._from_uuid(outcome.child_run), released_at=outcome.released_at)


_FAILURE_MESSAGE_GIVEN = (
    wc.CtxWaitFirstAnsChangedAnswerObservedFactWorkflowEndedFailureMessageGiven,
    wc.CtxWaitFirstAnsChangedAnswerObservedFactTaskEndedFailureMessageGiven,
    wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerObservedFactWorkflowEndedFailureMessageGiven,
    wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerObservedFactTaskEndedFailureMessageGiven,
)


def _ended_failure_of(
    failure: (
        wc.CtxWaitFirstAnsChangedAnswerObservedFactWorkflowEndedFailure
        | wc.CtxWaitFirstAnsChangedAnswerObservedFactTaskEndedFailure
        | wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerObservedFactWorkflowEndedFailure
        | wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerObservedFactTaskEndedFailure
        | None
    ),
) -> tuple[str, str | None]:
    """The code and the message of a failed run's ended fact; `None` for a message that the run did not give."""
    if failure is None:
        raise HorsiesDefect('ctx.wait', 'core contract broken: the ended fact of a failed run carries no failure')
    if isinstance(failure.message, _FAILURE_MESSAGE_GIVEN):
        return failure.error_code, failure.message.text
    return failure.error_code, None


def _workflow_state_enum(text: str) -> WorkflowRunStateCode:
    if text in ('COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED', 'DEADLINE_PASSED'):
        return WorkflowRunStateCode.ENDED
    return WorkflowRunStateCode(text)


def _end_kind_from_wf_state(text: str) -> RunEndKind:
    if text == 'EXPIRED':
        return RunEndKind.DEADLINE_PASSED
    if text in ('COMPLETED', 'FAILED', 'CANCELLED', 'DEADLINE_PASSED'):
        return RunEndKind(text)
    return RunEndKind.FAILED


def _decode_absent_reason(reason: str, call: CallName) -> RunNotFound | RunDroppedByRetention | RunNotFoundMayStillCommit:
    subj = _subject(call)
    if reason == 'RUN_DROPPED_BY_RETENTION':
        return RunDroppedByRetention(subject=subj, detail=reason)
    if reason == 'RUN_NOT_FOUND_MAY_STILL_COMMIT':
        return RunNotFoundMayStillCommit(subject=subj, detail=reason)
    return RunNotFound(subject=subj, detail=reason)


def _unwrap_stored_bytes(
    raw: bytes,
    *,
    role: CodecRole,
    root: CodecRoot,
    value_codec: ValueCodec | None,
    call: CallName,
) -> bytes | ValueErased:
    """Strip the 1-byte stored-value codec header (`0x00` plain, `0x01` custom codec)."""
    from horsies._app import CodecContext

    if not raw:
        return raw
    header = raw[0]
    body = raw[1:]
    if header == 0x00:
        return body
    if header == 0x01:
        if value_codec is None:
            raise HorsiesDefect('ValueCodec', f'custom-encoded stored value ({role.value}) received with no ValueCodec')
        decoded = value_codec.decode(body, CodecContext(role=role, root=root))
        if decoded is None:
            return ValueErased(subject=_subject(call), detail=f'stored value ({role.value}) erased by value codec')
        return decoded
    return raw


def _decode_change_answer(
    answer: wc.CtxWaitFirstAnsChangedAnswer | wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswer,
    member: WaitMember[Any],
    *,
    value_codec: ValueCodec | None = None,
) -> Any:
    from horsies._app import CodecRole
    from horsies._context import _ChangeMember

    cm = cast('_ChangeMember[Any]', member)
    if isinstance(answer, (wc.CtxWaitFirstAnsChangedAnswerRefused, wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerRefused)):
        if answer.refusal == 'WAIT_TARGET_RUNS_INSIDE_WAKE_UP':
            return WaitTargetRunsInsideWakeUp(subject=_subject(CallName.WAIT), detail=answer.refusal)
        return _decode_absent_reason(answer.refusal, CallName.WAIT)
    if isinstance(answer, (wc.CtxWaitFirstAnsChangedAnswerReplySignalNotFound, wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerReplySignalNotFound)):
        return RunDroppedByRetention(subject=_subject(CallName.WAIT_REPLY), detail='signal not found')
    if isinstance(answer, (wc.CtxWaitFirstAnsChangedAnswerReplyNotComing, wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerReplyNotComing)):
        return ReplyNotComing(
            cause=ReplyNotComingCause(answer.cause),
            receiver_end=_end_kind_from_wf_state(answer.receiver_end),
        )
    if isinstance(answer, (wc.CtxWaitFirstAnsChangedAnswerReplied, wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerReplied)):
        plain = _unwrap_stored_bytes(
            answer.stored_value,
            role=CodecRole.REPLY,
            root=WorkflowRunId._from_uuid(answer.codec_root),
            value_codec=value_codec,
            call=CallName.WAIT_REPLY,
        )
        if isinstance(plain, ValueErased):
            return plain
        return Ok(decode_bytes(plain, cm._value_type))
    fact = answer.fact
    if isinstance(fact, (wc.CtxWaitFirstAnsChangedAnswerObservedFactWorkflowState, wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerObservedFactWorkflowState)):
        st = decode_wf_state_record(fact.state, CallName.WAIT)
        tok = ChangeToken._from_raw(str(fact.state_change_seq))
        return Ok(Seen(st, tok, 0))
    if isinstance(fact, (wc.CtxWaitFirstAnsChangedAnswerObservedFactWorkflowPublished, wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerObservedFactWorkflowPublished)):
        plain = _unwrap_stored_bytes(
            fact.stored_value,
            role=CodecRole.PUBLISHED_VALUE,
            root=WorkflowRunId._from_uuid(fact.codec_root),
            value_codec=value_codec,
            call=CallName.WAIT,
        )
        if isinstance(plain, ValueErased):
            return plain
        val = decode_bytes(plain, cm._value_type)
        tok = ChangeToken._from_raw(str(fact.publish_count))
        return Ok(Seen(val, tok, 0))
    if isinstance(fact, (wc.CtxWaitFirstAnsChangedAnswerObservedFactTaskPublished, wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerObservedFactTaskPublished)):
        plain = _unwrap_stored_bytes(
            fact.stored_value,
            role=CodecRole.PUBLISHED_VALUE,
            root=TaskRunId._from_uuid(cm._run_uuid),
            value_codec=value_codec,
            call=CallName.WAIT,
        )
        if isinstance(plain, ValueErased):
            return plain
        val = decode_bytes(plain, cm._value_type)
        tok = ChangeToken._from_raw(str(fact.publish_count))
        return Ok(Seen(val, tok, 0))
    if isinstance(fact, (wc.CtxWaitFirstAnsChangedAnswerObservedFactWorkflowEnded, wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerObservedFactWorkflowEnded)):
        if fact.state == 'COMPLETED':
            if fact.stored_result is None:
                plain = b'null'
            else:
                unwrapped = _unwrap_stored_bytes(
                    fact.stored_result,
                    role=CodecRole.OUTPUT,
                    root=WorkflowRunId._from_uuid(fact.codec_root),
                    value_codec=value_codec,
                    call=CallName.WAIT,
                )
                if isinstance(unwrapped, ValueErased):
                    return unwrapped
                plain = unwrapped
            return Ok(decode_bytes(plain, cm._value_type, error_map=cm._error_map))
        if fact.state in ('CANCELLED', 'EXPIRED'):
            return cancelled_or_deadline_passed(
                'ctx.wait',
                ended_at=fact.ended_at,
                cancel_cause=fact.cancel_cause,
                deadline_cause=fact.deadline_cause,
            )
        err_plain: bytes | None = None
        if fact.stored_result is not None:
            unwrapped = _unwrap_stored_bytes(
                fact.stored_result,
                role=CodecRole.ERROR_DATA,
                root=WorkflowRunId._from_uuid(fact.codec_root),
                value_codec=value_codec,
                call=CallName.WAIT,
            )
            if isinstance(unwrapped, ValueErased):
                return unwrapped
            err_plain = unwrapped
        failure_code, failure_message = _ended_failure_of(fact.failure)
        return decode_error_outcome(
            failure_code,
            failure_message,
            err_plain,
            cm._error_map,
            ended_at=fact.ended_at,
            return_encoded=cm._return_encoded,
        )
    # TaskEnded
    if fact.outcome == 'COMPLETED':
        if fact.stored_result is None:
            plain = b'null'
        else:
            unwrapped = _unwrap_stored_bytes(
                fact.stored_result,
                role=CodecRole.OUTPUT,
                root=TaskRunId._from_uuid(cm._run_uuid),
                value_codec=value_codec,
                call=CallName.WAIT,
            )
            if isinstance(unwrapped, ValueErased):
                return unwrapped
            plain = unwrapped
        return Ok(decode_bytes(plain, cm._value_type, error_map=cm._error_map))
    if fact.outcome in ('CANCELLED', 'EXPIRED'):
        return cancelled_or_deadline_passed(
            'ctx.wait',
            ended_at=fact.ended_at,
            cancel_cause=fact.cancel_cause,
            deadline_cause=fact.deadline_cause,
        )
    if fact.failure is None:
        raise HorsiesDefect('ctx.wait', 'core contract broken: the ended fact of a failed run carries no failure')
    t_err_plain: bytes | None = None
    if fact.failure.stored_error_data is not None:
        unwrapped = _unwrap_stored_bytes(
            fact.failure.stored_error_data,
            role=CodecRole.ERROR_DATA,
            root=TaskRunId._from_uuid(cm._run_uuid),
            value_codec=value_codec,
            call=CallName.WAIT,
        )
        if isinstance(unwrapped, ValueErased):
            return unwrapped
        t_err_plain = unwrapped
    task_failure_code, task_failure_message = _ended_failure_of(fact.failure)
    return decode_error_outcome(
        task_failure_code,
        task_failure_message,
        t_err_plain,
        cm._error_map,
        ended_at=fact.ended_at,
        return_encoded=cm._return_encoded,
    )


def encode_wait_first_member(member: WaitMember[Any]) -> wc.CtxWaitFirstReqMembersItem:
    from horsies._context import Pending, _ChangeMember, _SignalArrival

    if isinstance(member, Pending):
        return wc.CtxWaitFirstReqMembersItemStep(
            handle=wc.CtxWaitFirstReqMembersItemStepHandle(
                step_seq=member._step_seq,
                kind=cast('Any', member._kind),
                task_run_id=member._task_run_id,
                child_workflow_run_id=member._child_workflow_run_id,
            )
        )
    if isinstance(member, _SignalArrival):
        if member._is_end_request:
            return wc.CtxWaitFirstReqMembersItemSignal(arrival=wc.CtxWaitFirstReqMembersItemSignalArrivalEndRequest())
        sig_name = getattr(member._signal_cls, SIGNAL_NAME_ATTR, '')
        mk: wc.CtxWaitFirstReqMembersItemSignalArrivalDeclaredMatchKey = (
            wc.CtxWaitFirstReqMembersItemSignalArrivalDeclaredMatchKeyNoKey()
            if member._match_key is None
            else wc.CtxWaitFirstReqMembersItemSignalArrivalDeclaredMatchKeyKey(key=member._match_key)
        )
        return wc.CtxWaitFirstReqMembersItemSignal(
            arrival=wc.CtxWaitFirstReqMembersItemSignalArrivalDeclared(name=str(sig_name), match_key=mk)
        )
    if isinstance(member, _ChangeMember):
        return wc.CtxWaitFirstReqMembersItemChange(member=_encode_change_member_first(member))
    raise HorsiesDefect('ctx.wait_first', f'unsupported wait member {type(member).__name__}')


def _encode_change_member_first(cm: Any) -> wc.CtxWaitFirstReqMembersItemChangeMember:
    if cm._kind == 'REPLY':
        sent = cast('SignalAwaitingReply[object]', cm._sent)
        return wc.CtxWaitFirstReqMembersItemChangeMemberReply(
            sent=wc.CtxWaitFirstReqMembersItemChangeMemberReplySent(
                receiver=wc.CtxWaitFirstReqMembersItemChangeMemberReplySentReceiver(
                    workflow_run_id=sent.run._uuid,
                    retention=encode_ctx_retention(
                        sent._retention,
                        wc.CtxWaitFirstReqMembersItemChangeMemberReplySentReceiverRetentionDays,
                        wc.CtxWaitFirstReqMembersItemChangeMemberReplySentReceiverRetentionForever,
                    ),
                ),
                dedup_digest=required_dedup_digest(sent, 'ctx.wait'),
            )
        )
    after: wc.CtxWaitFirstReqMembersItemChangeMemberObserveAfter = (
        wc.CtxWaitFirstReqMembersItemChangeMemberObserveAfterNotSeenYet()
    )
    if cm._after is not None:
        try:
            seq_val = int(cm._after.to_text())
        except ValueError:
            seq_val = 0
        if cm._kind == 'STATE':
            after = wc.CtxWaitFirstReqMembersItemChangeMemberObserveAfterStateChangeSeq(seq=seq_val)
        else:
            after = wc.CtxWaitFirstReqMembersItemChangeMemberObserveAfterPublishCount(count=seq_val)
    if cm._is_workflow:
        fact: wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRunFact
        if cm._kind == 'END':
            fact = wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRunFactEnd()
        elif cm._kind == 'STATE':
            fact = wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRunFactState()
        else:
            fact = wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRunFactPublishedValue(
                workflow_name=cm._def_name,
                value_name=cm._published_name or '',
            )
        watched: wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatched = (
            wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRun(
                run=wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRunRun(
                    workflow_run_id=cm._run_uuid,
                    retention=encode_ctx_retention(
                        cm._retention,
                        wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRunRunRetentionDays,
                        wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRunRunRetentionForever,
                    ),
                ),
                fact=fact,
            )
        )
    else:
        tfact: wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedTaskRunFact = (
            wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedTaskRunFactEnd()
            if cm._kind == 'END'
            else wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedTaskRunFactPublishedValue(
                task_name=cm._def_name,
                value_name=cm._published_name or '',
            )
        )
        watched = wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedTaskRun(
            run=wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedTaskRunRun(
                task_run_id=cm._run_uuid,
                retention=encode_ctx_retention(
                    cm._retention,
                    wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedTaskRunRunRetentionDays,
                    wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedTaskRunRunRetentionForever,
                ),
            ),
            fact=tfact,
        )
    return wc.CtxWaitFirstReqMembersItemChangeMemberObserve(watched=watched, after=after)


def encode_wait_all_member(member: WaitMember[Any]) -> wc.CtxWaitAllReqMembersItem:
    from horsies._context import Pending, _ChangeMember

    if isinstance(member, Pending):
        return wc.CtxWaitAllReqMembersItemStep(
            handle=wc.CtxWaitAllReqMembersItemStepHandle(
                step_seq=member._step_seq,
                kind=cast('Any', member._kind),
                task_run_id=member._task_run_id,
                child_workflow_run_id=member._child_workflow_run_id,
            )
        )
    if isinstance(member, _ChangeMember):
        return wc.CtxWaitAllReqMembersItemChange(member=_encode_change_member_all(member))
    raise HorsiesDefect('ctx.wait_all', f'unsupported wait_all member {type(member).__name__}')


def _encode_change_member_all(cm: Any) -> wc.CtxWaitAllReqMembersItemChangeMember:
    if cm._kind == 'REPLY':
        sent = cast('SignalAwaitingReply[object]', cm._sent)
        return wc.CtxWaitAllReqMembersItemChangeMemberReply(
            sent=wc.CtxWaitAllReqMembersItemChangeMemberReplySent(
                receiver=wc.CtxWaitAllReqMembersItemChangeMemberReplySentReceiver(
                    workflow_run_id=sent.run._uuid,
                    retention=encode_ctx_retention(
                        sent._retention,
                        wc.CtxWaitAllReqMembersItemChangeMemberReplySentReceiverRetentionDays,
                        wc.CtxWaitAllReqMembersItemChangeMemberReplySentReceiverRetentionForever,
                    ),
                ),
                dedup_digest=required_dedup_digest(sent, 'ctx.wait'),
            )
        )
    after: wc.CtxWaitAllReqMembersItemChangeMemberObserveAfter = (
        wc.CtxWaitAllReqMembersItemChangeMemberObserveAfterNotSeenYet()
    )
    if cm._after is not None:
        try:
            seq_val = int(cm._after.to_text())
        except ValueError:
            seq_val = 0
        if cm._kind == 'STATE':
            after = wc.CtxWaitAllReqMembersItemChangeMemberObserveAfterStateChangeSeq(seq=seq_val)
        else:
            after = wc.CtxWaitAllReqMembersItemChangeMemberObserveAfterPublishCount(count=seq_val)
    if cm._is_workflow:
        fact: wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRunFact
        if cm._kind == 'END':
            fact = wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRunFactEnd()
        elif cm._kind == 'STATE':
            fact = wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRunFactState()
        else:
            fact = wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRunFactPublishedValue(
                workflow_name=cm._def_name,
                value_name=cm._published_name or '',
            )
        watched: wc.CtxWaitAllReqMembersItemChangeMemberObserveWatched = (
            wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRun(
                run=wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRunRun(
                    workflow_run_id=cm._run_uuid,
                    retention=encode_ctx_retention(
                        cm._retention,
                        wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRunRunRetentionDays,
                        wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRunRunRetentionForever,
                    ),
                ),
                fact=fact,
            )
        )
    else:
        tfact: wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedTaskRunFact = (
            wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedTaskRunFactEnd()
            if cm._kind == 'END'
            else wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedTaskRunFactPublishedValue(
                task_name=cm._def_name,
                value_name=cm._published_name or '',
            )
        )
        watched = wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedTaskRun(
            run=wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedTaskRunRun(
                task_run_id=cm._run_uuid,
                retention=encode_ctx_retention(
                    cm._retention,
                    wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedTaskRunRunRetentionDays,
                    wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedTaskRunRunRetentionForever,
                ),
            ),
            fact=tfact,
        )
    return wc.CtxWaitAllReqMembersItemChangeMemberObserve(watched=watched, after=after)


def encode_wait_all_early(arr: _SignalArrival[Any]) -> wc.CtxWaitAllReqEarlyItem:
    if arr._is_end_request:
        return wc.CtxWaitAllReqEarlyItemEndRequest()
    sig_name = getattr(arr._signal_cls, SIGNAL_NAME_ATTR, '')
    mk: wc.CtxWaitAllReqEarlyItemDeclaredMatchKey = (
        wc.CtxWaitAllReqEarlyItemDeclaredMatchKeyNoKey()
        if arr._match_key is None
        else wc.CtxWaitAllReqEarlyItemDeclaredMatchKeyKey(key=arr._match_key)
    )
    return wc.CtxWaitAllReqEarlyItemDeclared(name=str(sig_name), match_key=mk)


class DurableContextEngine:
    """Shared request-encoding and answer-decoding logic for `AsyncWorkflowContext` and `WorkflowContext`."""

    __slots__ = ('_core', '_wf_name', '_origin', '_root_origin', '_value_codec')
    _core: _core.CoreDurableContext
    _wf_name: str
    _origin: Origin
    _root_origin: Origin
    _value_codec: ValueCodec | None

    def __init__(
        self, core_ctx: _core.CoreDurableContext, wf_name: str, *, value_codec: ValueCodec | None = None
    ) -> None:
        self._core = core_ctx
        self._wf_name = wf_name
        self._origin = decode_origin_dict(core_ctx.origin)
        self._root_origin = decode_origin_dict(core_ctx.root_origin)
        self._value_codec = value_codec

    async def _call_async(
        self,
        meta: bytes,
        values: bytes,
        decode_fn: Callable[[bytes, bytes], Any],
        *,
        call: CallName,
        allow_invalid_call: bool = False,
    ) -> Any:
        answered, ans_meta, ans_values = await self._core.dispatch_wire_async(meta, values)
        if not answered:
            return _handle_unanswered(ans_meta, ans_values, call=call, allow_invalid_call=allow_invalid_call)
        return decode_fn(ans_meta, ans_values)

    def _call_blocking(
        self,
        meta: bytes,
        values: bytes,
        decode_fn: Callable[[bytes, bytes], Any],
        *,
        call: CallName,
        allow_invalid_call: bool = False,
    ) -> Any:
        answered, ans_meta, ans_values = self._core.dispatch_wire_blocking(meta, values)
        if not answered:
            return _handle_unanswered(ans_meta, ans_values, call=call, allow_invalid_call=allow_invalid_call)
        return decode_fn(ans_meta, ans_values)

    def encode_run_step(
        self,
        task: Task[Any, Any, Any],
        input_val: object,
        deadline: Deadline | None,
        priority: int | None,
        end_hooks: Sequence[EndHook],
    ) -> tuple[bytes, bytes]:
        req = wc.CtxRunStepReq(
            task_name=task.name,
            plain_input=encode_value(input_val),
            queue_override=None,
            priority_override=priority,
            max_attempts=1 if task._retry._kind == 'NONE' else task._retry._max_attempts,
            limit_key_text=_limit_key_bytes(task._run_limit, input_val),
            end_hooks=_encode_hooks_for(
                end_hooks,
                wc.CtxRunStepReqEndHooksItemTask,
                wc.CtxRunStepReqEndHooksItemWorkflowVersion,
                wc.CtxRunStepReqEndHooksItemTaskDeadlineAfterEnd,
                wc.CtxRunStepReqEndHooksItemTaskDeadlineNoDeadline,
            ),
            deadline=encode_step_deadline(deadline),
        )
        return wc.encode_ctx_run_step(req)

    def encode_start_step(
        self,
        task: Task[Any, Any, Any],
        input_val: object,
        deadline: Deadline | None,
        priority: int | None,
        end_hooks: Sequence[EndHook],
    ) -> tuple[bytes, bytes]:
        req = wc.CtxStartStepReq(
            task_name=task.name,
            plain_input=encode_value(input_val),
            queue_override=None,
            priority_override=priority,
            max_attempts=1 if task._retry._kind == 'NONE' else task._retry._max_attempts,
            limit_key_text=_limit_key_bytes(task._run_limit, input_val),
            end_hooks=_encode_hooks_for(
                end_hooks,
                wc.CtxStartStepReqEndHooksItemTask,
                wc.CtxStartStepReqEndHooksItemWorkflowVersion,
                wc.CtxStartStepReqEndHooksItemTaskDeadlineAfterEnd,
                wc.CtxStartStepReqEndHooksItemTaskDeadlineNoDeadline,
            ),
            deadline=encode_start_step_deadline(deadline),
        )
        return wc.encode_ctx_start_step(req)

    def encode_run_inline_step(
        self,
        task: Task[Any, Any, Any],
        input_val: object,
        end_hooks: Sequence[EndHook],
    ) -> tuple[bytes, bytes]:
        req = wc.CtxRunInlineStepReq(
            task_name=task.name,
            plain_input=encode_value(input_val),
            config=wc.CtxRunInlineStepReqConfig(
                retry=wc.CtxRunInlineStepReqConfigRetryNoRetry(),
                attempt_timeout=task._timeout,
                stored_value_limit=CLUSTER_STORED_VALUE_LIMIT_BYTES,
            ),
            end_hooks=_encode_hooks_for(
                end_hooks,
                wc.CtxRunInlineStepReqEndHooksItemTask,
                wc.CtxRunInlineStepReqEndHooksItemWorkflowVersion,
                wc.CtxRunInlineStepReqEndHooksItemTaskDeadlineAfterEnd,
                wc.CtxRunInlineStepReqEndHooksItemTaskDeadlineNoDeadline,
            ),
        )
        return wc.encode_ctx_run_inline_step(req)

    def encode_run_database_step(
        self,
        task: DatabaseStepTask[Any, Any, Any],
        input_val: object,
        end_hooks: Sequence[EndHook],
    ) -> tuple[bytes, bytes]:
        req = wc.CtxRunDatabaseStepReq(
            task_name=task.name,
            plain_input=encode_value(input_val),
            config=wc.CtxRunDatabaseStepReqConfig(
                retry=wc.CtxRunDatabaseStepReqConfigRetryNoRetry(),
                step_timeout=task._timeout,
                stored_value_limit=CLUSTER_STORED_VALUE_LIMIT_BYTES,
            ),
            end_hooks=_encode_hooks_for(
                end_hooks,
                wc.CtxRunDatabaseStepReqEndHooksItemTask,
                wc.CtxRunDatabaseStepReqEndHooksItemWorkflowVersion,
                wc.CtxRunDatabaseStepReqEndHooksItemTaskDeadlineAfterEnd,
                wc.CtxRunDatabaseStepReqEndHooksItemTaskDeadlineNoDeadline,
            ),
        )
        return wc.encode_ctx_run_database_step(req)

    def encode_run_child(
        self,
        workflow: Workflow[Any, Any, Any],
        input_val: object,
        deadline: timedelta | None,
        end_hooks: Sequence[EndHook],
    ) -> tuple[bytes, bytes]:
        dl: wc.CtxRunChildReqDeadline = (
            wc.CtxRunChildReqDeadlineOfVersion()
            if deadline is None
            else wc.CtxRunChildReqDeadlineAfterDue(duration=deadline)
        )
        req = wc.CtxRunChildReq(
            workflow_name=workflow.name,
            version=workflow.version,
            plain_input=encode_value(input_val),
            priority_override=None,
            when_parent_ends='CANCEL',
            limit_key_text=_limit_key_bytes(workflow._run_limit, input_val),
            end_hooks=_encode_hooks_for(
                end_hooks,
                wc.CtxRunChildReqEndHooksItemTask,
                wc.CtxRunChildReqEndHooksItemWorkflowVersion,
                wc.CtxRunChildReqEndHooksItemTaskDeadlineAfterEnd,
                wc.CtxRunChildReqEndHooksItemTaskDeadlineNoDeadline,
            ),
            deadline=dl,
        )
        return wc.encode_ctx_run_child(req)

    def encode_start_child(
        self,
        workflow: Workflow[Any, Any, Any],
        input_val: object,
        when_parent_ends: ChildAtParentEnd,
        deadline: timedelta | None,
        end_hooks: Sequence[EndHook],
    ) -> tuple[bytes, bytes]:
        dl: wc.CtxStartChildReqDeadline = (
            wc.CtxStartChildReqDeadlineOfVersion()
            if deadline is None
            else wc.CtxStartChildReqDeadlineAfterDue(duration=deadline)
        )
        req = wc.CtxStartChildReq(
            workflow_name=workflow.name,
            version=workflow.version,
            plain_input=encode_value(input_val),
            priority_override=None,
            when_parent_ends=when_parent_ends.value,
            limit_key_text=_limit_key_bytes(workflow._run_limit, input_val),
            end_hooks=_encode_hooks_for(
                end_hooks,
                wc.CtxStartChildReqEndHooksItemTask,
                wc.CtxStartChildReqEndHooksItemWorkflowVersion,
                wc.CtxStartChildReqEndHooksItemTaskDeadlineAfterEnd,
                wc.CtxStartChildReqEndHooksItemTaskDeadlineNoDeadline,
            ),
            deadline=dl,
        )
        return wc.encode_ctx_start_child(req)

    def encode_send(
        self,
        task: Task[Any, Any, Any],
        input_val: object,
        key: Once | None,
        deadline: Deadline | None,
        delay: timedelta | datetime | None,
        priority: int | None,
        retention: Retention | None,
        queue: Queue | None,
    ) -> tuple[bytes, bytes]:
        ret = retention if retention is not None else task._retention
        due: wc.CtxSendReqDue
        if delay is None:
            due = wc.CtxSendReqDueImmediate()
        elif isinstance(delay, timedelta):
            due = wc.CtxSendReqDueAfterDelay(delay=delay)
        else:
            due = wc.CtxSendReqDueAt(instant=delay)
        dl: wc.CtxSendReqDeadline | None = None
        if deadline is not None:
            scope: Literal['BEFORE_FIRST_ATTEMPT', 'BEFORE_EVERY_ATTEMPT'] = (
                'BEFORE_FIRST_ATTEMPT' if deadline._scope == 'FIRST_ATTEMPT' else 'BEFORE_EVERY_ATTEMPT'
            )
            dl = (
                wc.CtxSendReqDeadlineAfterDue(duration=deadline._start_by, scope=scope)
                if isinstance(deadline._start_by, timedelta)
                else wc.CtxSendReqDeadlineAt(instant=deadline._start_by, scope=scope)
            )
        once_wire: wc.CtxSendReqOnce | None = None
        if key is not None:
            keep: wc.CtxSendReqOnceKeep = (
                wc.CtxSendReqOnceKeepForever()
                if key._keep is None
                else wc.CtxSendReqOnceKeepAfterEnd(
                    micros=(key._keep.days * 86_400 + key._keep.seconds) * 1_000_000 + key._keep.microseconds
                )
            )
            once_wire = wc.CtxSendReqOnce(key=key._key, keep=keep)
        declared_rl = _encode_ctx_declared_limit_send(task._run_limit, input_val)
        req = wc.CtxSendReq(
            task_run_id=None,
            task_name=task.name,
            queue_override=queue.name if queue is not None else None,
            priority=priority if priority is not None else task._execution.queue._priority,
            max_attempts=1 if task._retry._kind == 'NONE' else task._retry._max_attempts,
            retention=encode_ctx_retention(ret, wc.CtxSendReqRetentionDays, wc.CtxSendReqRetentionForever),
            plain_input=encode_value(input_val),
            due=due,
            deadline=dl,
            once=once_wire,
            declared_run_limit=declared_rl,
            trace=None,
            sent_at=None,
        )
        return wc.encode_ctx_send(req)

    def decode_send_answer(
        self, ans: wc.CtxSendAns, task: Task[Any, Any, Any], *, retention: Retention | None = None
    ) -> Any:
        match ans:
            case wc.CtxSendAnsSent(task_run_id=uid):
                run_ref: TaskRunRef[Any, Any, Any] = TaskRunRef(
                    TaskRunId._from_uuid(uid), task.name, task, retention=retention
                )
                return Ok(Sent(run_ref, False))
            case wc.CtxSendAnsKeyReplayed(task_run_id=uid):
                run_ref = TaskRunRef(TaskRunId._from_uuid(uid), task.name, task, retention=retention)
                return Ok(Sent(run_ref, True))
            case wc.CtxSendAnsRefused(refusal=ref):
                match ref:
                    case wc.CtxSendAnsRefusedRefusalKeyConflict(existing_run_id=eid):
                        return KeyConflict(
                            existing=TaskRunId._from_uuid(eid),
                            subject=_subject(CallName.SEND),
                            detail='key conflict',
                        )
                    case wc.CtxSendAnsRefusedRefusalRunLimitFull():
                        return RunLimitFull(limit='', max_open=0, subject=_subject(CallName.SEND), detail='run limit full')
                    case wc.CtxSendAnsRefusedRefusalInputRefused(cause=c):
                        return _make_invalid(CallName.SEND, RefusalCode.INPUT_REFUSED.value, 'input', c)
                    case _:
                        assert_never(ref)
            case _:
                assert_never(ans)

    def encode_start(
        self,
        workflow: Workflow[Any, Any, Any],
        input_val: object,
        key: Once | None,
        deadline: timedelta | None,
        delay: timedelta | datetime | None,
        priority: int | None,
        retention: Retention | None,
    ) -> tuple[bytes, bytes]:
        ret = retention if retention is not None else workflow._retention
        due: wc.CtxStartReqDue
        if delay is None:
            due = wc.CtxStartReqDueImmediate()
        elif isinstance(delay, timedelta):
            due = wc.CtxStartReqDueAfterDelay(delay=delay)
        else:
            due = wc.CtxStartReqDueAt(instant=delay)
        dl: wc.CtxStartReqDeadline = (
            wc.CtxStartReqDeadlineOfVersion()
            if deadline is None
            else wc.CtxStartReqDeadlineAfterDue(duration=deadline)
        )
        once_wire: wc.CtxStartReqOnce | None = None
        if key is not None:
            keep: wc.CtxStartReqOnceKeep = (
                wc.CtxStartReqOnceKeepForever()
                if key._keep is None
                else wc.CtxStartReqOnceKeepAfterEnd(
                    micros=(key._keep.days * 86_400 + key._keep.seconds) * 1_000_000 + key._keep.microseconds
                )
            )
            once_wire = wc.CtxStartReqOnce(key=key._key, keep=keep)
        declared_rl = _encode_ctx_declared_limit_start(workflow._run_limit, input_val)
        req = wc.CtxStartReq(
            workflow_run_id=None,
            workflow_name=workflow.name,
            version=workflow.version,
            priority_override=priority,
            retention=encode_ctx_retention(ret, wc.CtxStartReqRetentionDays, wc.CtxStartReqRetentionForever),
            plain_input=encode_value(input_val),
            due=due,
            deadline=dl,
            once=once_wire,
            declared_run_limit=declared_rl,
            trace=None,
            started_at=None,
        )
        return wc.encode_ctx_start(req)

    def decode_start_answer(
        self, ans: wc.CtxStartAns, workflow: Workflow[Any, Any, Any], *, retention: Retention | None = None
    ) -> Any:
        match ans:
            case wc.CtxStartAnsStarted(workflow_run_id=uid):
                wf_ref: WorkflowRunRef[Any, Any, Any] = WorkflowRunRef(
                    WorkflowRunId._from_uuid(uid), workflow.name, workflow.version, workflow, retention=retention
                )
                return Ok(Started(wf_ref, False))
            case wc.CtxStartAnsKeyReplayed(workflow_run_id=uid):
                wf_ref = WorkflowRunRef(
                    WorkflowRunId._from_uuid(uid), workflow.name, workflow.version, workflow, retention=retention
                )
                return Ok(Started(wf_ref, True))
            case wc.CtxStartAnsRefused(refusal=ref):
                match ref:
                    case wc.CtxStartAnsRefusedRefusalKeyConflict(existing_run_id=eid):
                        return KeyConflict(
                            existing=WorkflowRunId._from_uuid(eid),
                            subject=_subject(CallName.START),
                            detail='key conflict',
                        )
                    case wc.CtxStartAnsRefusedRefusalRunLimitFull():
                        return RunLimitFull(limit='', max_open=0, subject=_subject(CallName.START), detail='run limit full')
                    case wc.CtxStartAnsRefusedRefusalInputRefused(cause=c):
                        return _make_invalid(CallName.START, RefusalCode.INPUT_REFUSED.value, 'input', c)
                    case _:
                        assert_never(ref)
            case _:
                assert_never(ans)

    def encode_signal(
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[Any],
        match_key: str | None,
        dedup_key: str | None,
    ) -> tuple[bytes, bytes]:
        sig_name = getattr(type(payload), SIGNAL_NAME_ATTR, '')
        mk: wc.CtxSignalReqMatchKey = (
            wc.CtxSignalReqMatchKeyNoKey() if match_key is None else wc.CtxSignalReqMatchKeyKey(key=match_key)
        )
        dk: wc.CtxSignalReqDedup = (
            wc.CtxSignalReqDedupByRequestId() if dedup_key is None else wc.CtxSignalReqDedupByKey(key=dedup_key)
        )
        req = wc.CtxSignalReq(
            target=wc.CtxSignalReqTarget(
                workflow_run_id=run.id._uuid,
                retention=encode_ctx_retention(
                    retention_of_ref(run),
                    wc.CtxSignalReqTargetRetentionDays,
                    wc.CtxSignalReqTargetRetentionForever,
                ),
            ),
            expected_workflow_name=run.workflow_name,
            signal_name=str(sig_name),
            payload=encode_value(payload),
            match_key=mk,
            dedup=dk,
            request_id=uuid.uuid4(),
        )
        return wc.encode_ctx_signal(req)

    def decode_signal_answer(
        self,
        ans: wc.CtxSignalAns,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[Any],
    ) -> Any:
        reply_tp = extract_signal_reply_type(type(payload))
        has_reply = not is_never_type(reply_tp)
        match ans:
            case wc.CtxSignalAnsAccepted(answer=inner, sent=sent_meta):
                if isinstance(inner, wc.CtxSignalAnsAcceptedAnswerAccepted):
                    delivery = SignalDelivery(inner.delivery)
                    buffered: int | None = inner.buffered
                    sig_seq = inner.signal_seq
                elif isinstance(inner, wc.CtxSignalAnsAcceptedAnswerAlreadyApplied):
                    delivery = SignalDelivery(inner.delivery)
                    buffered = inner.buffered
                    sig_seq = inner.signal_seq
                else:
                    delivery = SignalDelivery.DUPLICATE
                    buffered = None
                    sig_seq = inner.signal_seq
                ret = decode_ctx_retention(sent_meta.receiver.retention)
                dd = sent_meta.dedup_digest
                if has_reply:
                    awaiting: SignalAwaitingReply[Any] = SignalAwaitingReply(
                        run.id, delivery, buffered, sig_seq, reply_tp, 1, dd, retention=ret
                    )
                    return Ok(awaiting)
                return Ok(SignalSent(run.id, delivery, buffered, sig_seq, 1, dd, retention=ret))
            case wc.CtxSignalAnsRefused(refusal=ref):
                return _decode_ctx_signal_refusal(ref, CallName.SIGNAL)
            case _:
                assert_never(ans)

    def encode_signal_or_start(
        self,
        workflow: Workflow[Any, Any, Any],
        input_val: object,
        payload: Signal[Any],
        key: Once,
        match_key: str | None,
        dedup_key: str | None,
    ) -> tuple[bytes, bytes]:
        sig_name = getattr(type(payload), SIGNAL_NAME_ATTR, '')
        keep: wc.CtxSignalOrStartReqStartOnceKeep = (
            wc.CtxSignalOrStartReqStartOnceKeepForever()
            if key._keep is None
            else wc.CtxSignalOrStartReqStartOnceKeepAfterEnd(
                micros=(key._keep.days * 86_400 + key._keep.seconds) * 1_000_000 + key._keep.microseconds
            )
        )
        declared_rl = _encode_ctx_declared_limit_sos(workflow._run_limit, input_val)
        mk: wc.CtxSignalOrStartReqMatchKey = (
            wc.CtxSignalOrStartReqMatchKeyNoKey()
            if match_key is None
            else wc.CtxSignalOrStartReqMatchKeyKey(key=match_key)
        )
        dk: wc.CtxSignalOrStartReqDedup = (
            wc.CtxSignalOrStartReqDedupByRequestId()
            if dedup_key is None
            else wc.CtxSignalOrStartReqDedupByKey(key=dedup_key)
        )
        req = wc.CtxSignalOrStartReq(
            start=wc.CtxSignalOrStartReqStart(
                workflow_run_id=None,
                workflow_name=workflow.name,
                version=workflow.version,
                priority_override=None,
                retention=encode_ctx_retention(
                    workflow._retention,
                    wc.CtxSignalOrStartReqStartRetentionDays,
                    wc.CtxSignalOrStartReqStartRetentionForever,
                ),
                plain_input=encode_value(input_val),
                due=wc.CtxSignalOrStartReqStartDueImmediate(),
                deadline=wc.CtxSignalOrStartReqStartDeadlineOfVersion(),
                once=wc.CtxSignalOrStartReqStartOnce(key=key._key, keep=keep),
                declared_run_limit=declared_rl,
                trace=None,
                started_at=None,
            ),
            signal_name=str(sig_name),
            payload=encode_value(payload),
            match_key=mk,
            dedup=dk,
        )
        return wc.encode_ctx_signal_or_start(req)

    def decode_signal_or_start_answer(
        self,
        ans: wc.CtxSignalOrStartAns,
        workflow: Workflow[Any, Any, Any],
        payload: Signal[Any],
    ) -> Any:
        from horsies._context import SignaledOrStarted

        reply_tp = extract_signal_reply_type(type(payload))
        has_reply = not is_never_type(reply_tp)
        match ans:
            case wc.CtxSignalOrStartAnsStartedWithSignal(
                workflow_run_id=uid, signal_seq=seq, delivery=deliv, buffered=buf, sent=sent_meta
            ):
                wf_id = WorkflowRunId._from_uuid(uid)
                ret = decode_ctx_retention(sent_meta.receiver.retention)
                dd = sent_meta.dedup_digest
                sig_obj: SignalSent | SignalAwaitingReply[Any]
                if has_reply:
                    sig_obj = SignalAwaitingReply[Any](
                        wf_id, SignalDelivery(deliv), buf, seq, reply_tp, 1, dd, retention=ret
                    )
                else:
                    sig_obj = SignalSent(wf_id, SignalDelivery(deliv), buf, seq, 1, dd, retention=ret)
                return Ok(SignaledOrStarted(workflow.ref(wf_id), True, sig_obj))
            case wc.CtxSignalOrStartAnsSignaledOpenRun(workflow_run_id=uid, answer=inner, sent=sent_meta):
                wf_id = WorkflowRunId._from_uuid(uid)
                if isinstance(inner, wc.CtxSignalOrStartAnsSignaledOpenRunAnswerAccepted):
                    deliv_enum = SignalDelivery(inner.delivery)
                    buf_val: int | None = inner.buffered
                    seq_val = inner.signal_seq
                elif isinstance(inner, wc.CtxSignalOrStartAnsSignaledOpenRunAnswerAlreadyApplied):
                    deliv_enum = SignalDelivery(inner.delivery)
                    buf_val = inner.buffered
                    seq_val = inner.signal_seq
                else:
                    deliv_enum = SignalDelivery.DUPLICATE
                    buf_val = None
                    seq_val = inner.signal_seq
                ret = decode_ctx_retention(sent_meta.receiver.retention)
                dd = sent_meta.dedup_digest
                sig_obj = (
                    SignalAwaitingReply[Any](wf_id, deliv_enum, buf_val, seq_val, reply_tp, 1, dd, retention=ret)
                    if has_reply
                    else SignalSent(wf_id, deliv_enum, buf_val, seq_val, 1, dd, retention=ret)
                )
                return Ok(SignaledOrStarted(workflow.ref(wf_id), False, sig_obj))
            case wc.CtxSignalOrStartAnsRefused(refusal=ref):
                return _decode_ctx_sos_refusal(ref)
            case _:
                assert_never(ans)

    def decode_read_state_answer(
        self, ans: wc.CtxReadOtherRunAns, run: TaskRunRef[object, object, object] | WorkflowRunRef[object, object, object]
    ) -> Any:
        match ans:
            case wc.CtxReadOtherRunAnsWorkflowState(state=st):
                return Ok(decode_wf_state_record(st, CallName.STATE))
            case wc.CtxReadOtherRunAnsTaskState(state=st):
                return Ok(decode_task_state_record(st, CallName.STATE))
            case wc.CtxReadOtherRunAnsRefused(refusal=r):
                return _decode_read_other_refusal(r, CallName.STATE)
            case _:
                raise HorsiesDefect('ctx.state', f'unexpected state read answer {type(ans).__name__}')

    def decode_read_published_answer(
        self,
        ans: wc.CtxReadOtherRunAns,
        published: PublishedValue[Any],
        run: TaskRunRef[object, object, object] | WorkflowRunRef[object, object, object],
    ) -> Any:
        from horsies._app import CodecRole

        match ans:
            case wc.CtxReadOtherRunAnsWorkflowPublished(stored_value=raw, codec_root=root_uid):
                plain = _unwrap_stored_bytes(
                    raw,
                    role=CodecRole.PUBLISHED_VALUE,
                    root=WorkflowRunId._from_uuid(root_uid),
                    value_codec=self._value_codec,
                    call=CallName.PUBLISHED,
                )
                if isinstance(plain, ValueErased):
                    return plain
                return Ok(decode_bytes(plain, published._value_type))
            case wc.CtxReadOtherRunAnsTaskPublished(stored_value=raw):
                plain = _unwrap_stored_bytes(
                    raw,
                    role=CodecRole.PUBLISHED_VALUE,
                    root=TaskRunId._from_uuid(run.id._uuid),
                    value_codec=self._value_codec,
                    call=CallName.PUBLISHED,
                )
                if isinstance(plain, ValueErased):
                    return plain
                return Ok(decode_bytes(plain, published._value_type))
            case wc.CtxReadOtherRunAnsNotPublished():
                return NotPublishedYet()
            case wc.CtxReadOtherRunAnsRefused(refusal=r):
                return _decode_read_other_refusal(r, CallName.PUBLISHED)
            case _:
                raise HorsiesDefect('ctx.published', f'unexpected published read answer {type(ans).__name__}')

    def decode_wait_first_answer(self, ans: wc.CtxWaitFirstAns, members: Sequence[WaitMember[Any]]) -> Any:
        from horsies._context import EndRequested, Pending, SignalReceived, TimeReached

        match ans:
            case wc.CtxWaitFirstAnsTimeReached(reached_at=at):
                return TimeReached(reached_at=at)
            case wc.CtxWaitFirstAnsStepEnded(member=idx, outcome=out):
                pending = cast('Pending[Any]', members[idx])
                return _decode_wait_step_outcome(out, ok_type=pending._ok_type, error_map=pending._error_map)
            case wc.CtxWaitFirstAnsSignalReceived(member=idx, signal=sig):
                arr = cast('_SignalArrival[Any]', members[idx])
                payload = decode_bytes(sig.payload, arr._signal_cls)
                return SignalReceived(
                    payload=payload,
                    match_key=sig.match_key,
                    sent_at=sig.sent_at,
                    signal_seq=sig.signal_seq,
                    raw_payload=sig.payload,
                    dedup_digest=sig.dedup_digest,
                )
            case wc.CtxWaitFirstAnsEndRequested(requested=req):
                return EndRequested._create(
                    requested_at=req.requested_at,
                    window_ends_at=req.window_ends_at,
                    reason=req.reason,
                    command_id=req.command_id,
                )
            case wc.CtxWaitFirstAnsChanged(member=idx, answer=ch_ans):
                return _decode_change_answer(ch_ans, members[idx], value_codec=self._value_codec)
            case _:
                assert_never(ans)

    def decode_wait_all_answer(
        self,
        ans: wc.CtxWaitAllAns,
        members: Sequence[WaitMember[Any]],
        early: Sequence[_SignalArrival[Any]],
    ) -> Any:
        from horsies._context import EndRequested, Pending, SignalReceived, TimeReached

        match ans:
            case wc.CtxWaitAllAnsTimeReached(reached_at=at):
                return TimeReached(reached_at=at)
            case wc.CtxWaitAllAnsEarlySignal(member=idx, signal=sig):
                arr = early[idx]
                payload = decode_bytes(sig.payload, arr._signal_cls)
                return SignalReceived(
                    payload=payload,
                    match_key=sig.match_key,
                    sent_at=sig.sent_at,
                    signal_seq=sig.signal_seq,
                    raw_payload=sig.payload,
                    dedup_digest=sig.dedup_digest,
                )
            case wc.CtxWaitAllAnsEarlyEndRequest(requested=req):
                return EndRequested._create(
                    requested_at=req.requested_at,
                    window_ends_at=req.window_ends_at,
                    reason=req.reason,
                    command_id=req.command_id,
                )
            case wc.CtxWaitAllAnsAllEnded(members=items):
                results: list[object] = []
                for m, item in zip(members, items, strict=True):
                    if isinstance(item, wc.CtxWaitAllAnsAllEndedMembersItemStep):
                        pending = cast('Pending[Any]', m)
                        results.append(
                            _decode_wait_step_outcome(
                                item.outcome, ok_type=pending._ok_type, error_map=pending._error_map
                            )
                        )
                    else:
                        results.append(_decode_change_answer(item.answer, m, value_codec=self._value_codec))
                return tuple(results)
            case _:
                assert_never(ans)

    def decode_command_wf_answer(self, ans: wc.CtxCommandWorkflowRunAns, call: CallName) -> Any:
        subj = _subject(call)
        match ans:
            case wc.CtxCommandWorkflowRunAnsAnswered(answer=inner):
                if isinstance(inner, (wc.CtxCommandWorkflowRunAnsAnsweredAnswerApplied, wc.CtxCommandWorkflowRunAnsAnsweredAnswerAlreadyApplied)):
                    return Ok(CommandCommitted(applied_at=inner.applied_at))
                if isinstance(inner, wc.CtxCommandWorkflowRunAnsAnsweredAnswerVersionMoveRecorded):
                    return Ok(VersionMoveRecorded(version=inner.version))
                return Ok(CommandAlreadyInTargetState())
            case wc.CtxCommandWorkflowRunAnsAbsent(reason=r):
                return _decode_absent_reason(r, call)
            case wc.CtxCommandWorkflowRunAnsRefused(refusal=ref):
                return _decode_ctx_cmd_wf_refusal(ref, subj)
            case _:
                assert_never(ans)

    def decode_cancel_task_answer(self, ans: wc.CtxCancelTaskRunAns) -> Any:
        subj = _subject(CallName.CANCEL_RUN)
        match ans:
            case wc.CtxCancelTaskRunAnsApplied(applied_at=at):
                return Ok(CommandCommitted(applied_at=at))
            case wc.CtxCancelTaskRunAnsAlreadyCancelling():
                return Ok(CommandAlreadyInTargetState())
            case wc.CtxCancelTaskRunAnsAlreadyEnded(outcome=out, ended_at=at):
                return RunAlreadyEnded(end=RunEndKind(out), ended_at=at, subject=subj, detail='task run already ended')
            case wc.CtxCancelTaskRunAnsRefusedTaskRunning():
                return CancelRefusedTaskRunning(subject=subj, detail='task is running')
            case wc.CtxCancelTaskRunAnsTaskRunIsStepOfWorkflowRun(workflow_run_id=wid):
                return TaskRunIsStepOfWorkflowRun(workflow_run=WorkflowRunId._from_uuid(wid), subject=subj, detail='task is step of workflow')
            case wc.CtxCancelTaskRunAnsAbsent():
                return RunNotFound(subject=subj, detail='task run not found')
            case _:
                assert_never(ans)

    def decode_request_end_answer(self, ans: wc.CtxRequestEndAns) -> Any:
        subj = _subject(CallName.REQUEST_WORKFLOW_END)
        match ans:
            case wc.CtxRequestEndAnsAnswered(answer=inner):
                if isinstance(inner, wc.CtxRequestEndAnsAnsweredAnswerRecorded):
                    return Ok(EndRequestRecorded(window_ends_at=inner.window_ends_at, earlier_request_kept=False))
                return Ok(EndRequestRecorded(window_ends_at=inner.window_ends_at, earlier_request_kept=True))
            case wc.CtxRequestEndAnsAbsent(reason=r):
                return _decode_absent_reason(r, CallName.REQUEST_WORKFLOW_END)
            case wc.CtxRequestEndAnsRefused(refusal=ref):
                match ref:
                    case wc.CtxRequestEndAnsRefusedRefusalGraphRunRefusesEndRequest():
                        return GraphRunRefusesEndRequest(subject=subj, detail='graph run refuses end request')
                    case wc.CtxRequestEndAnsRefusedRefusalNotAllowedInState(state=st):
                        return CommandNotAllowedInState(state=_workflow_state_enum(st), subject=subj, detail=f'not allowed in {st}')
                    case wc.CtxRequestEndAnsRefusedRefusalRunAlreadyEnded(state=st, ended_at=at):
                        return RunAlreadyEnded(end=_end_kind_from_wf_state(st), ended_at=at, subject=subj, detail='already ended')
                    case wc.CtxRequestEndAnsRefusedRefusalCommandOnOwnRun():
                        return CommandOnOwnRun(subject=subj, detail='command on own run')
                    case wc.CtxRequestEndAnsRefusedRefusalRequestRecordLostToRetention():
                        return RunDroppedByRetention(subject=subj, detail='request record lost to retention')
                    case _:
                        assert_never(ref)
            case _:
                assert_never(ans)

    def segment_steps_left(self) -> int:
        answered, ans_meta, ans_values = self._core.segment_steps_left()
        if not answered:
            _handle_unanswered(ans_meta, ans_values, call=CallName.START)
        return wc.decode_ctx_segment_steps_left_answer(ans_meta, ans_values)

    def new_segment(self, workflow: DurableFunction[Any, Any, Any], input_val: object) -> Ok[NewSegment] | NewSegmentWithOpenSteps:
        from horsies._context import NewSegment

        if workflow.name != self._wf_name:
            raise HorsiesDefect(
                'ctx.new_segment',
                f'new_segment names the workflow `{workflow.name}`; a segment continues the workflow `{self._wf_name}` only',
            )
        carry = encode_value(input_val)
        meta, values = wc.encode_ctx_new_segment(
            wc.CtxNewSegmentReq(carry=carry, target_workflow=workflow.name, target_version=workflow.version)
        )
        answered, ans_meta, ans_values = self._core.new_segment(meta, values)
        if not answered:
            res = _handle_unanswered(
                ans_meta, ans_values, call=CallName.START, allow_new_segment_refusal=True
            )
            return cast('NewSegmentWithOpenSteps', res)
        ans = wc.decode_ctx_new_segment_answer(ans_meta, ans_values)
        if isinstance(ans, wc.CtxNewSegmentAnsNewSegment):
            tv = ans.target_version if ans.target_version is not None else workflow.version
            return Ok(NewSegment(_carry=ans.carry, _target_version=tv))
        return Ok(NewSegment(_carry=carry, _target_version=workflow.version))


def _encode_ctx_declared_limit_send(
    run_limit: RunLimit | KeyedRunLimit | None, input_val: object
) -> wc.CtxSendReqDeclaredRunLimit | None:
    from horsies._definitions import RunLimit

    if run_limit is None:
        return None
    if isinstance(run_limit, RunLimit):
        return wc.CtxSendReqDeclaredRunLimit(
            limit_name=run_limit._name, scope='WHOLE_LIMIT', limit_key_digest=uuid.UUID(int=0)
        )
    key_bytes = _limit_key_bytes(run_limit, input_val)
    return wc.CtxSendReqDeclaredRunLimit(
        limit_name=run_limit._limit._name,
        scope=cast("Literal['WHOLE_LIMIT', 'INPUT_FIELD', 'CREATING_RUN']", run_limit._scope),
        limit_key_digest=_limit_key_digest(key_bytes) if key_bytes is not None else uuid.UUID(int=0),
    )


def _encode_ctx_declared_limit_start(
    run_limit: RunLimit | KeyedRunLimit | None, input_val: object
) -> wc.CtxStartReqDeclaredRunLimit | None:
    from horsies._definitions import RunLimit

    if run_limit is None:
        return None
    if isinstance(run_limit, RunLimit):
        return wc.CtxStartReqDeclaredRunLimit(
            limit_name=run_limit._name, scope='WHOLE_LIMIT', limit_key_digest=uuid.UUID(int=0)
        )
    key_bytes = _limit_key_bytes(run_limit, input_val)
    return wc.CtxStartReqDeclaredRunLimit(
        limit_name=run_limit._limit._name,
        scope=cast("Literal['WHOLE_LIMIT', 'INPUT_FIELD', 'CREATING_RUN']", run_limit._scope),
        limit_key_digest=_limit_key_digest(key_bytes) if key_bytes is not None else uuid.UUID(int=0),
    )


def _encode_ctx_declared_limit_sos(
    run_limit: RunLimit | KeyedRunLimit | None, input_val: object
) -> wc.CtxSignalOrStartReqStartDeclaredRunLimit | None:
    from horsies._definitions import RunLimit

    if run_limit is None:
        return None
    if isinstance(run_limit, RunLimit):
        return wc.CtxSignalOrStartReqStartDeclaredRunLimit(
            limit_name=run_limit._name, scope='WHOLE_LIMIT', limit_key_digest=uuid.UUID(int=0)
        )
    key_bytes = _limit_key_bytes(run_limit, input_val)
    return wc.CtxSignalOrStartReqStartDeclaredRunLimit(
        limit_name=run_limit._limit._name,
        scope=cast("Literal['WHOLE_LIMIT', 'INPUT_FIELD', 'CREATING_RUN']", run_limit._scope),
        limit_key_digest=_limit_key_digest(key_bytes) if key_bytes is not None else uuid.UUID(int=0),
    )


def _decode_read_other_refusal(r: str, call: CallName) -> Any:
    subj = _subject(call)
    if r == 'RUN_OF_ANOTHER_DEFINITION':
        return RunOfAnotherDefinition(found=NamedTarget(kind=NameKind.WORKFLOW, name=''), subject=subj, detail=r)
    return _decode_absent_reason(r, call)


def _decode_ctx_signal_refusal(ref: wc.CtxSignalAnsRefusedRefusal, call: CallName) -> Any:
    subj = _subject(call)
    if isinstance(ref, wc.CtxSignalAnsRefusedRefusalAbsent):
        return _decode_absent_reason(ref.reason, call)
    sig = ref.refusal
    match sig:
        case wc.CtxSignalAnsRefusedRefusalSignalRefusalRunEnding():
            return SignalRefusedWorkflowRunEnding(subject=subj, detail='workflow run ending')
        case wc.CtxSignalAnsRefusedRefusalSignalRefusalRunEnded(end=end, ended_at=ended_at):
            return RunAlreadyEnded(end=RunEndKind(end), ended_at=ended_at, subject=subj, detail='workflow run ended')
        case wc.CtxSignalAnsRefusedRefusalSignalRefusalRunOfAnotherDefinition():
            return RunOfAnotherDefinition(found=NamedTarget(kind=NameKind.WORKFLOW, name=''), subject=subj, detail='another definition')
        case wc.CtxSignalAnsRefusedRefusalSignalRefusalNotDeclared():
            return _make_invalid(call, RefusalCode.SIGNAL_NOT_DECLARED.value, 'payload', 'signal not declared')
        case wc.CtxSignalAnsRefusedRefusalSignalRefusalBufferFull(buffer_limit=bl):
            return SignalBufferFull(buffer_limit=bl, subject=subj, detail='signal buffer full')
        case wc.CtxSignalAnsRefusedRefusalSignalRefusalDedupKeyConflict(first_sent_at=at):
            return SignalDedupKeyConflict(first_sent_at=at, subject=subj, detail='signal dedup key conflict')
        case wc.CtxSignalAnsRefusedRefusalSignalRefusalPayloadOverLimit():
            return _make_invalid(call, RefusalCode.VALUE_TOO_LARGE.value, 'payload', 'signal payload over limit')
        case _:
            assert_never(sig)


def _decode_ctx_sos_refusal(ref: wc.CtxSignalOrStartAnsRefusedRefusal) -> Any:
    subj = _subject(CallName.SIGNAL_OR_START)
    match ref:
        case wc.CtxSignalOrStartAnsRefusedRefusalKeyRunEnding(workflow_run_id=wid):
            return KeyRunEnding(run=WorkflowRunId._from_uuid(wid), subject=subj, detail='key run ending')
        case wc.CtxSignalOrStartAnsRefusedRefusalKeyRunEndedInsideWindow(workflow_run_id=wid, window_ends_at=at):
            if at is None:
                return KeyRunEndedKeyKeptForever(ended_run=WorkflowRunId._from_uuid(wid), subject=subj, detail='key kept forever')
            return KeyRunEndedInsideWindow(ended_run=WorkflowRunId._from_uuid(wid), window_ends_at=at, subject=subj, detail='key ended inside window')
        case wc.CtxSignalOrStartAnsRefusedRefusalSignal(refusal=sig):
            if isinstance(sig, wc.CtxSignalOrStartAnsRefusedRefusalSignalRefusalBufferFull):
                return SignalBufferFull(buffer_limit=sig.buffer_limit, subject=subj, detail='buffer full')
            if isinstance(sig, wc.CtxSignalOrStartAnsRefusedRefusalSignalRefusalDedupKeyConflict):
                return SignalDedupKeyConflict(first_sent_at=sig.first_sent_at, subject=subj, detail='dedup conflict')
            if isinstance(sig, wc.CtxSignalOrStartAnsRefusedRefusalSignalRefusalNotDeclared):
                return _make_invalid(CallName.SIGNAL_OR_START, RefusalCode.SIGNAL_NOT_DECLARED.value, 'payload', 'signal not declared')
            return _make_invalid(CallName.SIGNAL_OR_START, RefusalCode.VALUE_TOO_LARGE.value, 'payload', 'signal refused')
        case wc.CtxSignalOrStartAnsRefusedRefusalStart(refusal=st):
            if isinstance(st, wc.CtxSignalOrStartAnsRefusedRefusalStartRefusalKeyConflict):
                return KeyConflict(existing=WorkflowRunId._from_uuid(st.existing_run_id), subject=subj, detail='key conflict')
            if isinstance(st, wc.CtxSignalOrStartAnsRefusedRefusalStartRefusalRunLimitFull):
                return RunLimitFull(limit='', max_open=0, subject=subj, detail='run limit full')
            return _make_invalid(CallName.SIGNAL_OR_START, RefusalCode.INPUT_REFUSED.value, 'input', st.cause)
        case _:
            assert_never(ref)


def _decode_ctx_cmd_wf_refusal(ref: wc.CtxCommandWorkflowRunAnsRefusedRefusal, subj: RefusalSubject) -> Any:
    match ref:
        case wc.CtxCommandWorkflowRunAnsRefusedRefusalNotAllowedInState(state=st):
            return CommandNotAllowedInState(state=_workflow_state_enum(st), subject=subj, detail=f'not allowed in {st}')
        case wc.CtxCommandWorkflowRunAnsRefusedRefusalRunAlreadyEnded(state=st, ended_at=at):
            return RunAlreadyEnded(end=_end_kind_from_wf_state(st), ended_at=at, subject=subj, detail='already ended')
        case wc.CtxCommandWorkflowRunAnsRefusedRefusalNotQuarantined():
            return NotQuarantined(subject=subj, detail='not quarantined')
        case wc.CtxCommandWorkflowRunAnsRefusedRefusalQuarantineNotCurrent(current=cur):
            return QuarantineNotCurrent(current=QuarantineId._from_parts(cur, None), subject=subj, detail='quarantine not current')
        case wc.CtxCommandWorkflowRunAnsRefusedRefusalCommandOnOwnRun():
            return CommandOnOwnRun(subject=subj, detail='command on own run')
        case wc.CtxCommandWorkflowRunAnsRefusedRefusalRequestRecordLostToRetention():
            return RunDroppedByRetention(subject=subj, detail='request record lost')
        case wc.CtxCommandWorkflowRunAnsRefusedRefusalVersionMoveOfGraphRun():
            return VersionMoveOfGraphRun(subject=subj, detail='graph run cannot move version')
        case wc.CtxCommandWorkflowRunAnsRefusedRefusalVersionNotRegistered(version=v):
            return _make_invalid(subj.call, RefusalCode.COUNT_OUT_OF_RANGE.value, 'version', f'version {v} not registered')
        case wc.CtxCommandWorkflowRunAnsRefusedRefusalVersionMoveChangesRunLimit():
            return VersionMoveChangesRunLimit(subject=subj, detail='version move changes run limit')
        case wc.CtxCommandWorkflowRunAnsRefusedRefusalVersionMoveDropsBufferedSignal(signal=sig):
            return VersionMoveDropsBufferedSignal(signal=sig, subject=subj, detail=f'drops buffered signal {sig}')
        case _:
            assert_never(ref)


def encode_durable_return_dict(result: object) -> dict[str, object]:
    """Convert a Python durable body return value (`Ok|Err|EndRunCancelled|NewSegment`) to bridge dict."""
    from horsies._context import EndRunCancelled, NewSegment

    if isinstance(result, Ok):
        val = cast('Ok[object]', result).value
        return {'kind': 'COMPLETED', 'output': encode_value(val)}
    if isinstance(result, Err):
        err_val = cast('Err[object]', result).error
        code, message, data_bytes = extract_declared_error_payload(err_val)
        return {'kind': 'FAILED', 'error_code': code, 'error_message': message, 'error_data': data_bytes}
    if isinstance(result, NewSegment):
        return {'kind': 'NEW_SEGMENT', 'carry': result._carry, 'target_version': result._target_version}
    if isinstance(result, EndRunCancelled):
        return {'kind': 'CANCELLED_BY_END_REQUEST', 'command_id': str(result._command_id)}
    raise TypeError(f'durable body must return Ok, Err, EndRunCancelled, or NewSegment; got {type(result).__name__}')


def wrap_async_durable_body(
    wf: DurableFunction[Any, Any, Any], *, value_codec: ValueCodec | None = None
) -> Callable[[_core.CoreDurableContext], Any]:
    """Wrap an `async def` durable function body for `bridge/src/app_code.rs`."""
    from horsies._context import AsyncWorkflowContext

    async def _runner(core_ctx: _core.CoreDurableContext) -> dict[str, object]:
        ctx = AsyncWorkflowContext(DurableContextEngine(core_ctx, wf.name, value_codec=value_codec))
        try:
            decoded_in = decode_bytes(core_ctx.input_bytes, wf._input_type)
            res = await wf._body(ctx, decoded_in)
            return encode_durable_return_dict(res)
        except _HorsiesSuspend:
            return {'kind': 'SUSPENDED'}
        except Exception as exc:
            return {'kind': 'RAISED', 'error_type': type(exc).__name__, 'message': str(exc)}

    return _runner


def wrap_blocking_durable_body(
    wf: DurableFunction[Any, Any, Any], *, value_codec: ValueCodec | None = None
) -> Callable[[_core.CoreDurableContext], dict[str, object]]:
    """Wrap a blocking `def` durable function body for `bridge/src/app_code.rs`."""
    from horsies._context import WorkflowContext

    def _runner(core_ctx: _core.CoreDurableContext) -> dict[str, object]:
        ctx = WorkflowContext(DurableContextEngine(core_ctx, wf.name, value_codec=value_codec))
        try:
            decoded_in = decode_bytes(core_ctx.input_bytes, wf._input_type)
            res = wf._body(ctx, decoded_in)
            return encode_durable_return_dict(res)
        except _HorsiesSuspend:
            return {'kind': 'SUSPENDED'}
        except Exception as exc:
            return {'kind': 'RAISED', 'error_type': type(exc).__name__, 'message': str(exc)}

    return _runner
