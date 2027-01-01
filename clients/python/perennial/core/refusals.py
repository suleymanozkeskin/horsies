"""Decoder from core wire refusal records to v10 reasons, and to the wire answers that are outcomes in v10."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Final, Literal, cast

from perennial._catalog.wire_common import RefusalRecord, WireDecodeError, decode_refusal_record
from perennial._outcomes import (
    AlreadyRerun,
    AlreadySent,
    AlreadyStarted,
    BatchSent,
    BatchStarted,
    KeyedBatchSent,
    KeyedBatchStarted,
    Ok,
    Rerun,
    Sent,
    Signaled,
    SignaledOpenRun,
    Started,
    StartedWithSignal,
)
from perennial._reasons import (
    ApplyRefused,
    AttemptLostClaim,
    BatchItemKeyConflict,
    BatchItemRefused,
    BatchItemRunLimitFull,
    CallerTransactionCode,
    CallerTransactionFailed,
    CallName,
    CancelRefusedTaskRunning,
    CommandNotAllowedInState,
    CommandOnOwnRun,
    DeployCode,
    DeployError,
    FeedGap,
    FeedPositionAheadOfReader,
    FeedReaderNotRegistered,
    FireTimeTakenByAnotherRun,
    GraphNotBuiltYet,
    PerennialDefect,
    IdRangeClosed,
    InvalidCall,
    InvalidCallCode,
    ItemLimitReached,
    KeyRunEndedInsideWindow,
    KeyRunEndedKeyKeptForever,
    KeyRunEnding,
    NamedTarget,
    NameKind,
    NewSegmentWithOpenSteps,
    NotQuarantined,
    OutcomeUnknowable,
    QuarantineNotCurrent,
    Reason,
    ReasonCode,
    ReasonSubject,
    RepeatRefusalCode,
    RepeatRefusedFirstCallNotCommitted,
    RepeatRefusedFirstMayArrive,
    RepeatRefusedFirstStillRuns,
    ReplyLost,
    RerunRefusedSourceCompleted,
    RerunRefusedSourceNotEnded,
    RerunSourceIsChild,
    RetryCondition,
    RunAlreadyEnded,
    RunDroppedByRetention,
    RunDroppedOutsideRetention,
    RunLimitFull,
    RunNotFound,
    RunNotFoundMayStillCommit,
    RunOfAnotherDefinition,
    ScheduleOwnedByCode,
    ScheduleWasRemoved,
    SchemaVersions,
    SignalBufferFull,
    SignalDedupKeyConflict,
    SignalRefusedWorkflowRunEnding,
    StepNotInGraph,
    StepNotRecordedYet,
    TaskRunIsStepOfWorkflowRun,
    TokenOfAnotherRun,
    TransientCode,
    TransientError,
    ValueErased,
    VersionMoveChangesRunLimit,
    VersionMoveDropsBufferedSignal,
    WaitTargetRunsInsideWakeUp,
    WhyUnknown,
    WorkEndedWithNoAnswer,
    WorkerAlreadyDeclaredDead,
    WorkerNotFound,
)
from perennial._runs import (
    FeedPosition,
    QuarantineId,
    TaskRunId,
    TaskRunStateCode,
    WorkflowRunId,
    WorkflowRunStateCode,
)
from perennial.core.end_kind import run_end_kind_of


@dataclass(frozen=True, slots=True)
class KeyConflictWire:
    """The key names a run made from another request (an outcome in v10, never a reason)."""

    existing: TaskRunId | WorkflowRunId
    subject: ReasonSubject
    detail: str


@dataclass(frozen=True, slots=True)
class ScheduleNameTakenWire:
    """A schedule with this name exists with other settings (an outcome in v10, never a reason)."""

    subject: ReasonSubject
    detail: str


@dataclass(frozen=True, slots=True)
class LostWriteWire:
    """The reply of a write was lost (`OutcomeUnknown`). `text` is the stored form, `new_runs` the runs it pre-assigned, and
    `retry` follows the recorded keying of the call."""

    new_runs: tuple[TaskRunId | WorkflowRunId, ...]
    text: str
    retry: Literal[RetryCondition.SAME_CALL_AGAIN, RetryCondition.ONLY_AS_REPEAT]
    why: WhyUnknown
    subject: ReasonSubject
    detail: str
    decoder: LostDecoder | None


@dataclass(frozen=True, slots=True)
class CallAgainWire:
    """The reply of a write was lost (`OutcomeUnknownCallAgain`): the same call again is safe and the core stores no
    lost-call text or pre-assigned run ids for it."""

    subject: ReasonSubject
    detail: str


@dataclass(frozen=True, slots=True)
class ReadsTheStateWire:
    """The reply of a command, a schedule create or a schedule fire was lost (`OutcomeUnknownReadsTheState`): the same
    call again acts on the state that it finds, and the core stores no lost-call text for it."""

    subject: ReasonSubject
    detail: str


@dataclass(frozen=True, slots=True)
class UnmappedReasonWire:
    """A wire refusal class that the v10 API has no reason for (its failure is recorded by the core, or the type system
    forbids the call). `refusal_class` names it; the call that can meet it decides."""

    refusal_class: str
    subject: ReasonSubject
    detail: str


type RepairedWrite = (
    Sent
    | AlreadySent
    | BatchSent
    | KeyedBatchSent
    | Started
    | AlreadyStarted
    | BatchStarted
    | KeyedBatchStarted
    | Signaled
    | SignaledOpenRun
    | StartedWithSignal
    | Rerun
    | AlreadyRerun
)
type LostDecoder = Callable[[object], RepairedWrite]
"""Reads the repaired answer of a repeat into the outcome of the lost write."""

type WireRefusal = Reason | KeyConflictWire | ScheduleNameTakenWire | LostWriteWire | CallAgainWire | ReadsTheStateWire | UnmappedReasonWire

if TYPE_CHECKING:
    from perennial._codes import ApplyRefusedDeploy, ApplyRefusedInvalid

_EPOCH: Final[datetime] = datetime(1970, 1, 1, tzinfo=timezone.utc)

type _NoPayloadBuilder = Callable[[ReasonSubject, str], Reason]

_NO_PAYLOAD_CLASSES: Final[dict[str, _NoPayloadBuilder]] = {
    'RunNotFound': lambda s, d: RunNotFound(subject=s, detail=d),
    'RunDroppedByRetention': lambda s, d: RunDroppedByRetention(subject=s, detail=d),
    'RunDroppedOutsideRetention': lambda s, d: RunDroppedOutsideRetention(subject=s, detail=d),
    'SignalRefusedWorkflowRunEnding': lambda s, d: SignalRefusedWorkflowRunEnding(subject=s, detail=d),
    'ScheduleWasRemoved': lambda s, d: ScheduleWasRemoved(subject=s, detail=d),
    'RepeatRefusedFirstCallNotCommitted': lambda s, d: RepeatRefusedFirstCallNotCommitted(subject=s, detail=d),
    'RunNotFoundMayStillCommit': lambda s, d: RunNotFoundMayStillCommit(subject=s, detail=d),
    'CancelRefusedTaskRunning': lambda s, d: CancelRefusedTaskRunning(subject=s, detail=d),
    'TokenOfAnotherRun': lambda s, d: TokenOfAnotherRun(subject=s, detail=d),
    'WaitTargetRunsInsideWakeUp': lambda s, d: WaitTargetRunsInsideWakeUp(subject=s, detail=d),
    'CommandOnOwnRun': lambda s, d: CommandOnOwnRun(subject=s, detail=d),
    'AttemptLostClaim': lambda s, d: AttemptLostClaim(subject=s, detail=d),
    'VersionMoveChangesRunLimit': lambda s, d: VersionMoveChangesRunLimit(subject=s, detail=d),
    'FeedPositionAheadOfReader': lambda s, d: FeedPositionAheadOfReader(subject=s, detail=d),
    'ScheduleOwnedByCode': lambda s, d: ScheduleOwnedByCode(subject=s, detail=d),
    'NotQuarantined': lambda s, d: NotQuarantined(subject=s, detail=d),
    'RerunRefusedSourceCompleted': lambda s, d: RerunRefusedSourceCompleted(subject=s, detail=d),
    'StepNotInGraph': lambda s, d: StepNotInGraph(subject=s, detail=d),
    'IdRangeClosed': lambda s, d: IdRangeClosed(subject=s, detail=d),
    'WorkerNotFound': lambda s, d: WorkerNotFound(subject=s, detail=d),
    'ValueErased': lambda s, d: ValueErased(subject=s, detail=d),
    'RerunRefusedSourceNotEnded': lambda s, d: RerunRefusedSourceNotEnded(subject=s, detail=d),
    'StepNotRecordedYet': lambda s, d: StepNotRecordedYet(subject=s, detail=d),
    'GraphNotBuiltYet': lambda s, d: GraphNotBuiltYet(subject=s, detail=d),
    'FeedReaderNotRegistered': lambda s, d: FeedReaderNotRegistered(subject=s, detail=d),
}

_UNMAPPED_REASON_CLASSES: Final[frozenset[str]] = frozenset(
    {
        'OutputAfterLimit',
        'InlineStepHasNoOutput',
        'SignalAlreadyReplied',
    }
)


def decode_refusal(
    meta: bytes,
    *,
    lost_decoder: LostDecoder | None = None,
) -> WireRefusal:
    """Decode a wire refusal metadata record into a v10 reason, or into the wire answer that is an outcome in v10."""
    try:
        rec = decode_refusal_record(meta)
        return decode_refusal_from_record(rec, lost_decoder=lost_decoder)
    except (ValueError, KeyError) as err:
        raise PerennialDefect('wire.refusal', f'malformed core refusal record: {err}') from err


def _code_of[C: (TransientCode, DeployCode, InvalidCallCode)](catalog: type[C], text: str, rec_class: str) -> C:
    try:
        return catalog(text)
    except ValueError as err:
        raise WireDecodeError(f'{rec_class} code {text!r} is not in the {catalog.__name__} catalog') from err


def decode_refusal_from_record(
    rec: RefusalRecord,
    *,
    lost_decoder: LostDecoder | None = None,
) -> WireRefusal:
    """Convert a parsed `RefusalRecord` into the exact v10 reason object or wire answer."""
    subject = _decode_subject(rec.call, rec.target)
    detail = rec.detail
    cls_name = rec.refusal_class

    match cls_name:
        case 'Transient':
            return TransientError(code=_code_of(TransientCode, rec.code, cls_name), subject=subject, detail=detail)
        case 'Deploy':
            return DeployError(code=_code_of(DeployCode, rec.code, cls_name), subject=subject, detail=detail)
        case 'InvalidCall':
            if rec.field is None:
                raise PerennialDefect('wire.refusal', f'core fact missing: the InvalidCall refusal {rec.code} names no field')
            return InvalidCall(
                code=_code_of(InvalidCallCode, rec.code, cls_name),
                field=rec.field,
                subject=subject,
                detail=detail,
            )
        case 'ScheduleNameTaken':
            return ScheduleNameTakenWire(subject=subject, detail=detail)
        case 'OutcomeUnknownCallAgain':
            return CallAgainWire(subject=subject, detail=detail)
        case 'OutcomeUnknownReadsTheState':
            return ReadsTheStateWire(subject=subject, detail=detail)
        case _ if cls_name in _UNMAPPED_REASON_CLASSES:
            return UnmappedReasonWire(refusal_class=cls_name, subject=subject, detail=detail)
        case 'CommandIdReused':
            # The client makes a new command id for each call, so no program can cause this refusal.
            raise PerennialDefect('wire.refusal', f'the command id of the call was used for another command: {detail}')
        case _:
            simple = _NO_PAYLOAD_CLASSES.get(cls_name)
            if simple is not None:
                return simple(subject, detail)
    return _decode_payload_refusal(cls_name, rec.payload, subject, detail, lost_decoder=lost_decoder)


# SAFETY: `payload` is the parsed JSON object of the core refusal record; each field is read through `_req_str`, `_req_int` or a `_parse_*` function that checks its shape before the value is used.
def _decode_payload_refusal(
    cls_name: str,
    payload: Mapping[str, object],
    subject: ReasonSubject,
    detail: str,
    *,
    lost_decoder: LostDecoder | None,
) -> WireRefusal:
    match cls_name:
        case 'KeyConflict':
            return KeyConflictWire(existing=_parse_run_id(payload['existing']), subject=subject, detail=detail)
        case 'RunOfAnotherDefinition':
            return RunOfAnotherDefinition(found=_parse_named_target(payload['found']), subject=subject, detail=detail)
        case 'TaskRunIsStepOfWorkflowRun':
            return TaskRunIsStepOfWorkflowRun(workflow_run=_parse_wf_id(payload['workflow_run']), subject=subject, detail=detail)
        case 'SignalDedupKeyConflict':
            return SignalDedupKeyConflict(first_sent_at=_parse_micros_dt(payload['first_sent_at']), subject=subject, detail=detail)
        case 'RunAlreadyEnded':
            return RunAlreadyEnded(
                end=run_end_kind_of(_req_str(payload['end']), 'wire.refusal'),
                ended_at=_parse_micros_dt(payload['ended_at']),
                subject=subject,
                detail=detail,
            )
        case 'RunLimitFull':
            return RunLimitFull(limit=_req_str(payload['limit']), max_open=_req_int(payload['max_open']), subject=subject, detail=detail)
        case 'CommandNotAllowedInState':
            return CommandNotAllowedInState(state=_parse_state_code(payload['state']), subject=subject, detail=detail)
        case 'SignalBufferFull':
            return SignalBufferFull(buffer_limit=_req_int(payload['buffer_limit']), subject=subject, detail=detail)
        case 'ItemLimitReached':
            return ItemLimitReached(items=_req_int(payload['items']), subject=subject, detail=detail)
        case 'ApplyRefused':
            return ApplyRefused(
                # SAFETY: the core refuses an apply only with codes of `ApplyRefusedDeploy` and `ApplyRefusedInvalid`; `_code_of` has checked that the code is in the full catalog of its class.
                cause=cast('DeployError[ApplyRefusedDeploy] | InvalidCall[ApplyRefusedInvalid]', _parse_apply_cause(payload['cause'], subject, detail)),
                subject=subject,
                detail=detail,
            )
        case 'OutcomeUnknown':
            return _decode_outcome_unknown(
                payload['lost_call'], decode_why_unknown(payload['why']), subject, detail, lost_decoder=lost_decoder
            )
        case 'OutcomeUnknowable':
            return OutcomeUnknowable(run_ids=_parse_runs_to_reconcile(payload['run_ids']), subject=subject, detail=detail)
        case _:
            return _decode_payload_refusal_part2(cls_name, payload, subject, detail)


# SAFETY: `payload` is the parsed JSON object of the core refusal record (as in `_decode_payload_refusal`); each field is read through `_req_str`, `_req_int` or a `_parse_*` function that checks its shape before the value is used.
def _decode_payload_refusal_part2(
    cls_name: str,
    payload: Mapping[str, object],
    subject: ReasonSubject,
    detail: str,
) -> Reason:
    match cls_name:
        case 'CallerTransactionFailed':
            return CallerTransactionFailed(cause=_parse_caller_cause(payload['cause']), subject=subject, detail=detail)
        case 'RerunSourceIsChild':
            return RerunSourceIsChild(root=_parse_wf_id(payload['root']), subject=subject, detail=detail)
        case 'NewSegmentWithOpenSteps':
            return NewSegmentWithOpenSteps(open_steps=_req_int(payload['open_steps']), subject=subject, detail=detail)
        case 'VersionMoveDropsBufferedSignal':
            return VersionMoveDropsBufferedSignal(signal=_req_str(payload['signal']), subject=subject, detail=detail)
        case 'FireTimeTakenByAnotherRun':
            return FireTimeTakenByAnotherRun(run_id=_parse_run_id(payload['run']), subject=subject, detail=detail)
        case 'BatchItemRefused':
            return _parse_batch_item_refusal(_req_int(payload['item']), payload['cause'], subject, detail)
        case 'BatchItemKeyConflict':
            return BatchItemKeyConflict(
                item=_req_int(payload['item']),
                existing=_parse_run_id(payload['existing']),
                subject=subject,
                detail=detail,
            )
        case 'BatchItemRunLimitFull':
            return BatchItemRunLimitFull(
                item=_req_int(payload['item']),
                limit=_req_str(payload['limit']),
                subject=subject,
                detail=detail,
            )
        case 'QuarantineNotCurrent':
            run_id = subject.target if isinstance(subject.target, WorkflowRunId) else None
            return QuarantineNotCurrent(current=_parse_current_quarantine(payload['current'], run_id), subject=subject, detail=detail)
        case 'FeedGap':
            return FeedGap(lowest_position=_parse_feed_gap_pos(payload['lowest_position']), subject=subject, detail=detail)
        case 'WorkerAlreadyDeclaredDead':
            return WorkerAlreadyDeclaredDead(dead_at=_parse_micros_dt(payload['dead_at']), subject=subject, detail=detail)
        case 'KeyRunEnding':
            return KeyRunEnding(run_id=_parse_wf_id(payload['run']), subject=subject, detail=detail)
        case 'KeyRunEndedInsideWindow':
            return KeyRunEndedInsideWindow(
                ended_run=_parse_wf_id(payload['ended_run']),
                window_ends_at=_parse_micros_dt(payload['window_ends_at']),
                subject=subject,
                detail=detail,
            )
        case 'KeyRunEndedKeyKeptForever':
            return KeyRunEndedKeyKeptForever(ended_run=_parse_wf_id(payload['ended_run']), subject=subject, detail=detail)
        case _:
            raise WireDecodeError(f'unknown refusal class {cls_name!r}')


# SAFETY: `raw_target` is the parsed JSON object of the refusal subject; its `kind` is read through `_req_str` and the rest through `_parse_*` functions that check the shape of each value.
def _decode_subject(call_text: str, raw_target: dict[str, object] | None) -> ReasonSubject:
    call = CallName(call_text)
    if raw_target is None:
        return ReasonSubject(call=call, target=None)
    kind = _req_str(raw_target.get('kind'))
    match kind:
        case 'run':
            return ReasonSubject(call=call, target=_parse_run_id(raw_target['run']))
        case 'named':
            return ReasonSubject(call=call, target=_parse_named_target(raw_target['named']))
        case 'schema_versions':
            return ReasonSubject(call=call, target=_parse_schema_versions(raw_target))
        case _:
            raise WireDecodeError(f'unknown refusal subject target kind {kind!r}')


# SAFETY: `raw` is a parsed JSON value of unknown shape; `_req_dict` checks that it is an object, and `_req_str` checks `kind` and `id`.
def _parse_run_id(raw: object) -> TaskRunId | WorkflowRunId:
    d = _req_dict(raw)
    kind = _req_str(d.get('kind'))
    uid = uuid.UUID(_req_str(d.get('id')))
    match kind:
        case 'task':
            return TaskRunId._from_uuid(uid)
        case 'workflow':
            return WorkflowRunId._from_uuid(uid)
        case _:
            raise WireDecodeError(f'unknown run id kind {kind!r}')


# SAFETY: `raw` is a parsed JSON value of unknown shape; `_req_str` checks that it is a text before `uuid.UUID` reads it.
def _parse_wf_id(raw: object) -> WorkflowRunId:
    return WorkflowRunId._from_uuid(uuid.UUID(_req_str(raw)))


# SAFETY: `raw` is the parsed JSON object of the refusal subject; `found`, `build` and `oldest_served` are read through `_req_int`.
def _parse_schema_versions(raw: dict[str, object]) -> SchemaVersions:
    oldest_served = raw.get('oldest_served')
    return SchemaVersions(
        found=_req_int(raw.get('found')),
        build=_req_int(raw.get('build')),
        oldest_served=None if oldest_served is None else _req_int(oldest_served),
    )


# SAFETY: `raw` is a parsed JSON value of unknown shape; `_req_dict` checks that it is an object, and `_req_str` checks `name_kind` and `name`.
def _parse_named_target(raw: object) -> NamedTarget:
    d = _req_dict(raw)
    return NamedTarget(kind=NameKind(_req_str(d.get('name_kind'))), name=_req_str(d.get('name')))


# SAFETY: `raw` is a parsed JSON value of unknown shape; `_req_int` checks that it is an integer.
def _parse_micros_dt(raw: object) -> datetime:
    return _EPOCH + timedelta(microseconds=_req_int(raw))


# SAFETY: `raw` is a parsed JSON value of unknown shape; `_req_dict` checks that it is an object, and `_req_str` checks `run_kind` and `state`.
def _parse_state_code(raw: object) -> TaskRunStateCode | WorkflowRunStateCode:
    d = _req_dict(raw)
    run_kind = _req_str(d.get('run_kind'))
    state = _req_str(d.get('state'))
    if run_kind == 'task':
        return TaskRunStateCode(state)
    if run_kind == 'workflow':
        return WorkflowRunStateCode(state)
    raise WireDecodeError(f'unknown state run_kind {run_kind!r}')


# SAFETY: `raw` is a parsed JSON value of unknown shape; `_req_dict` checks that it is an object, and `_req_str` checks `class`, `code` and `field`.
def _parse_apply_cause(raw: object, subject: ReasonSubject, detail: str) -> DeployError | InvalidCall:
    d = _req_dict(raw)
    cls_name = _req_str(d.get('class'))
    code_text = _req_str(d.get('code'))
    if cls_name == 'Deploy':
        return DeployError(code=_code_of(DeployCode, code_text, 'ApplyRefused'), subject=subject, detail=detail)
    if cls_name == 'InvalidCall':
        return InvalidCall(
            code=_code_of(InvalidCallCode, code_text, 'ApplyRefused'),
            field=_req_str(d.get('field')),
            subject=subject,
            detail=detail,
        )
    raise WireDecodeError(f'unknown apply cause class {cls_name!r}')


# SAFETY: `raw` is a parsed JSON value of unknown shape; `_req_dict` checks that it is an object, and `_req_str` checks `class`, `code` and `field`.
def _parse_batch_item_refusal(item: int, raw: object, subject: ReasonSubject, detail: str) -> Reason:
    d = _req_dict(raw)
    cls_name = _req_str(d.get('class'))
    if cls_name == 'KeyConflict':
        return BatchItemKeyConflict(item=item, existing=_parse_run_id(d['existing']), subject=subject, detail=detail)
    if cls_name == 'InvalidCall':
        cause = InvalidCall(
            code=_code_of(InvalidCallCode, _req_str(d.get('code')), 'BatchItemRefused'),
            field=_req_str(d.get('field')),
            subject=subject,
            detail=detail,
        )
        return BatchItemRefused(item=item, cause=cause, subject=subject, detail=detail)
    raise WireDecodeError(f'unknown batch cause class {cls_name!r}')


# SAFETY: `raw` is a parsed JSON value of unknown shape; `_req_dict` checks that it is an object, and `_req_str` checks `code`.
def _parse_caller_cause(raw: object) -> TransientCode | DeployCode | CallerTransactionCode:
    text = _req_str(_req_dict(raw).get('code'))
    for alone in CallerTransactionCode:
        if text == alone.value:
            return alone
    try:
        return TransientCode(text)
    except ValueError:
        return _code_of(DeployCode, text, 'CallerTransactionFailed')


# SAFETY: `raw` is the `keying` value of a parsed JSON object; the `match` below accepts the two texts of a keying and refuses every other value.
def _lost_call_retry(
    raw: object,
) -> Literal[RetryCondition.SAME_CALL_AGAIN, RetryCondition.ONLY_AS_REPEAT]:
    """The retry value of a lost reply by the keying that the core gives: `KEYED` makes the same call again safe,
    `UNKEYED` only a repeat."""
    match raw:
        case 'KEYED':
            return RetryCondition.SAME_CALL_AGAIN
        case 'UNKEYED':
            return RetryCondition.ONLY_AS_REPEAT
        case _:
            raise WireDecodeError(f'lost_call.keying must be KEYED or UNKEYED, got {raw!r}')


_REFUSAL_CODES_BY_TEXT: dict[str, ReasonCode | TransientCode | DeployCode | InvalidCallCode] = {
    code.value: code
    for catalog in (ReasonCode, TransientCode, DeployCode, InvalidCallCode)
    for code in catalog
}


def _refusal_code(text: str) -> RepeatRefusalCode:
    """The code of a refusal of a repeat: a code of a closed reason catalog, or `'KEY_CONFLICT'`."""
    if text == 'KEY_CONFLICT':
        return 'KEY_CONFLICT'
    found = _REFUSAL_CODES_BY_TEXT.get(text)
    if found is not None:
        return found
    raise WireDecodeError(f'why.refusal is no code of a refusal: {text!r}')


# SAFETY: `raw` is a parsed JSON value of unknown shape; `_req_dict` checks that it is an object, and every field is read through `_req_str` or `_parse_micros_dt`.
def decode_why_unknown(raw: object) -> WhyUnknown:
    d = _req_dict(raw)
    kind = _req_str(d.get('kind'))
    match kind:
        case 'REPLY_LOST':
            return ReplyLost()
        case 'WORK_ENDED_WITH_NO_ANSWER':
            return WorkEndedWithNoAnswer()
        case 'REPEAT_REFUSED_FIRST_MAY_ARRIVE':
            return RepeatRefusedFirstMayArrive(
                refusal=_refusal_code(_req_str(d.get('refusal'))), final_from=_parse_micros_dt(d.get('final_from'))
            )
        case 'REPEAT_REFUSED_FIRST_STILL_RUNS':
            return RepeatRefusedFirstStillRuns(refusal=_refusal_code(_req_str(d.get('refusal'))))
        case _:
            raise WireDecodeError(f'why.kind names no reason of an unknown outcome: {kind!r}')


# SAFETY: `raw` is a parsed JSON value of unknown shape; `_req_dict` checks that it is an object, and every field is read through `_req_*` or a `_parse_*` function.
def _decode_outcome_unknown(
    raw: object,
    why: WhyUnknown,
    subject: ReasonSubject,
    detail: str,
    *,
    lost_decoder: LostDecoder | None,
) -> LostWriteWire:
    d = _req_dict(raw)
    runs_raw = d.get('new_runs')
    if not isinstance(runs_raw, list):
        raise WireDecodeError('lost_call.new_runs must be list')
    # SAFETY: `isinstance(runs_raw, list)` above holds; `_parse_run_id` checks every item.
    new_runs = tuple(_parse_run_id(item) for item in cast('list[object]', runs_raw))
    return LostWriteWire(
        new_runs=new_runs,
        text=_req_str(d.get('text')),
        retry=_lost_call_retry(d.get('keying')),
        why=why,
        subject=subject,
        detail=detail,
        decoder=lost_decoder,
    )


# SAFETY: `raw` is a parsed JSON value of unknown shape; `_req_dict` checks that it is an object, and `_req_str` checks `kind`.
def _parse_runs_to_reconcile(raw: object) -> tuple[TaskRunId | WorkflowRunId, ...]:
    d = _req_dict(raw)
    kind = _req_str(d.get('kind'))
    if kind == 'no_run_exists':
        return ()
    if kind == 'runs':
        runs_raw = d.get('runs')
        if not isinstance(runs_raw, list):
            raise WireDecodeError('run_ids.runs must be list')
        # SAFETY: `isinstance(runs_raw, list)` above holds; `_parse_run_id` checks every item.
        return tuple(_parse_run_id(item) for item in cast('list[object]', runs_raw))
    raise WireDecodeError(f'unknown run_ids kind {kind!r}')


# SAFETY: `raw` is a parsed JSON value of unknown shape; `_req_dict` checks that it is an object, and `_req_str` checks `kind` and `quarantine_id`.
def _parse_current_quarantine(raw: object, workflow_run_id: WorkflowRunId | None = None) -> QuarantineId | None:
    d = _req_dict(raw)
    kind = _req_str(d.get('kind'))
    if kind == 'no_quarantine':
        return None
    if kind == 'quarantine':
        seq = int(_req_str(d.get('quarantine_id')))
        return QuarantineId._from_parts(seq, None if workflow_run_id is None else workflow_run_id._uuid)
    raise WireDecodeError(f'unknown current quarantine kind {kind!r}')


# SAFETY: `raw` is a parsed JSON value of unknown shape; `_req_dict` checks that it is an object, and `_req_str` checks `text`.
def _parse_feed_gap_pos(raw: object) -> FeedPosition:
    d = _req_dict(raw)
    text = _req_str(d.get('text'))
    parsed = FeedPosition.parse(text)
    if isinstance(parsed, Ok):
        return parsed.value
    raise WireDecodeError(f'invalid FeedGap lowest_position {text!r}')


# SAFETY: `raw` is a parsed JSON value of unknown shape; the `isinstance` check below refuses everything but an object.
def _req_dict(raw: object) -> dict[str, object]:
    if not isinstance(raw, dict):
        raise WireDecodeError(f'expected dict, got {type(raw).__name__}')
    # SAFETY: `isinstance(raw, dict)` above holds; a JSON object has text keys only.
    return cast('dict[str, object]', raw)


# SAFETY: `raw` is a parsed JSON value of unknown shape; the `isinstance` check below refuses everything but a text.
def _req_str(raw: object) -> str:
    if not isinstance(raw, str):
        raise WireDecodeError(f'expected str, got {type(raw).__name__}')
    return raw


# SAFETY: `raw` is a parsed JSON value of unknown shape; the `isinstance` check below refuses everything but an integer.
def _req_int(raw: object) -> int:
    if isinstance(raw, bool) or not isinstance(raw, int):
        raise WireDecodeError(f'expected int, got {type(raw).__name__}')
    return raw
