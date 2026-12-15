"""Exhaustive decoder from core wire refusal records to v9 Refusal subclasses."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import uuid
from collections.abc import Callable, Mapping
from datetime import datetime, timedelta, timezone
from typing import Any, Final, cast

from horsies._catalog.wire_common import RefusalRecord, WireDecodeError, decode_refusal_record
from horsies._results import (
    ApplyRefused,
    AttemptLostClaim,
    BatchItemRefused,
    BatchItemRunLimitFull,
    CallerTransactionFailed,
    CallName,
    CancelRefusedTaskRunning,
    CommandNotAllowedInState,
    CommandOnOwnRun,
    DeployError,
    FeedGap,
    FeedPositionAheadOfReader,
    FeedReaderNotRegistered,
    FireTimeTakenByAnotherRun,
    GraphNotBuiltYet,
    GraphRunRefusesEndRequest,
    HorsiesDefect,
    IdRangeClosed,
    InlineStepHasNoOutput,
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
    OutcomeUnknowable,
    OutcomeUnknown,
    OutcomeUnknownCallAgain,
    OutputAfterLimit,
    QuarantineNotCurrent,
    Refusal,
    RefusalCode,
    RefusalSubject,
    SchemaVersions,
    RepeatRefusedFirstCallNotCommitted,
    RerunRefusedSourceCompleted,
    RerunRefusedSourceNotEnded,
    RerunSourceIsChild,
    RunAlreadyEnded,
    RunDroppedByRetention,
    RunEndKind,
    RunLimitFull,
    RunNotFound,
    RunNotFoundMayStillCommit,
    RunOfAnotherDefinition,
    ScheduleNameTaken,
    ScheduleOwnedByCode,
    ScheduleWasRemoved,
    SignalAlreadyReplied,
    SignalBufferFull,
    SignalDedupKeyConflict,
    SignalRefusedWorkflowRunEnded,
    SignalRefusedWorkflowRunEnding,
    StepLimitReached,
    StepNotInGraph,
    StepNotRecordedYet,
    TaskRunIsStepOfWorkflowRun,
    TokenOfAnotherRun,
    TransientError,
    ValueErased,
    VersionMoveChangesRunLimit,
    VersionMoveDropsBufferedSignal,
    VersionMoveOfGraphRun,
    WaitTargetRunsInsideWakeUp,
    WorkerAlreadyDeclaredDead,
    WorkerNotFound,
)
from horsies._runs import (
    FeedPosition,
    QuarantineId,
    TaskRunId,
    TaskRunStateCode,
    WorkflowRunId,
    WorkflowRunStateCode,
)

_EPOCH: Final[datetime] = datetime(1970, 1, 1, tzinfo=timezone.utc)

type _NoPayloadBuilder = Callable[[RefusalSubject, str], Refusal]

_NO_PAYLOAD_CLASSES: Final[dict[str, _NoPayloadBuilder]] = {
    'GraphRunRefusesEndRequest': lambda s, d: GraphRunRefusesEndRequest(subject=s, detail=d),
    'ScheduleNameTaken': lambda s, d: ScheduleNameTaken(subject=s, detail=d),
    'RunNotFound': lambda s, d: RunNotFound(subject=s, detail=d),
    'RunDroppedByRetention': lambda s, d: RunDroppedByRetention(subject=s, detail=d),
    'SignalRefusedWorkflowRunEnding': lambda s, d: SignalRefusedWorkflowRunEnding(subject=s, detail=d),
    'AttemptLostClaim': lambda s, d: AttemptLostClaim(subject=s, detail=d),
    'OutputAfterLimit': lambda s, d: OutputAfterLimit(subject=s, detail=d),
    'InlineStepHasNoOutput': lambda s, d: InlineStepHasNoOutput(subject=s, detail=d),
    'ScheduleWasRemoved': lambda s, d: ScheduleWasRemoved(subject=s, detail=d),
    'RepeatRefusedFirstCallNotCommitted': lambda s, d: RepeatRefusedFirstCallNotCommitted(subject=s, detail=d),
    'RunNotFoundMayStillCommit': lambda s, d: RunNotFoundMayStillCommit(subject=s, detail=d),
    'CancelRefusedTaskRunning': lambda s, d: CancelRefusedTaskRunning(subject=s, detail=d),
    'OutcomeUnknownCallAgain': lambda s, d: OutcomeUnknownCallAgain(subject=s, detail=d),
    'TokenOfAnotherRun': lambda s, d: TokenOfAnotherRun(subject=s, detail=d),
    'WaitTargetRunsInsideWakeUp': lambda s, d: WaitTargetRunsInsideWakeUp(subject=s, detail=d),
    'CommandOnOwnRun': lambda s, d: CommandOnOwnRun(subject=s, detail=d),
    'VersionMoveOfGraphRun': lambda s, d: VersionMoveOfGraphRun(subject=s, detail=d),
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


def decode_refusal(
    meta: bytes,
    *,
    lost_decoder: Callable[[object], Any] | None = None,
) -> Refusal:
    """Decode a wire refusal metadata record into its concrete v9 `Refusal` subclass."""
    try:
        rec = decode_refusal_record(meta)
        return decode_refusal_from_record(rec, lost_decoder=lost_decoder)
    except (WireDecodeError, ValueError, KeyError) as err:
        raise HorsiesDefect('wire.refusal', f'malformed core refusal record: {err}') from err


def decode_refusal_from_record(
    rec: RefusalRecord,
    *,
    lost_decoder: Callable[[object], Any] | None = None,
) -> Refusal:
    """Convert a parsed `RefusalRecord` into the exact v9 refusal object."""
    subject = _decode_subject(rec.call, rec.target)
    detail = rec.detail
    cls_name = rec.refusal_class

    if cls_name == 'Transient':
        return TransientError(code=cast('Any', RefusalCode(rec.code)), subject=subject, detail=detail)
    if cls_name == 'Deploy':
        return DeployError(code=cast('Any', RefusalCode(rec.code)), subject=subject, detail=detail)
    if cls_name == 'InvalidCall':
        return InvalidCall(
            code=cast('Any', RefusalCode(rec.code)),
            field=rec.field or '',
            subject=subject,
            detail=detail,
        )
    simple = _NO_PAYLOAD_CLASSES.get(cls_name)
    if simple is not None:
        return simple(subject, detail)
    return _decode_payload_refusal(cls_name, rec.payload, subject, detail, lost_decoder=lost_decoder)


def _decode_payload_refusal(
    cls_name: str,
    payload: Mapping[str, object],
    subject: RefusalSubject,
    detail: str,
    *,
    lost_decoder: Callable[[object], Any] | None,
) -> Refusal:
    if cls_name == 'KeyConflict':
        return KeyConflict(existing=_parse_run_id(payload['existing']), subject=subject, detail=detail)
    if cls_name == 'RunOfAnotherDefinition':
        return RunOfAnotherDefinition(found=_parse_named_target(payload['found']), subject=subject, detail=detail)
    if cls_name == 'TaskRunIsStepOfWorkflowRun':
        return TaskRunIsStepOfWorkflowRun(workflow_run=_parse_wf_id(payload['workflow_run']), subject=subject, detail=detail)
    if cls_name == 'SignalDedupKeyConflict':
        return SignalDedupKeyConflict(first_sent_at=_parse_micros_dt(payload['first_sent_at']), subject=subject, detail=detail)
    if cls_name == 'RunAlreadyEnded':
        return RunAlreadyEnded(
            end=RunEndKind(_req_str(payload['end'])),
            ended_at=_parse_micros_dt(payload['ended_at']),
            subject=subject,
            detail=detail,
        )
    if cls_name == 'SignalRefusedWorkflowRunEnded':
        return SignalRefusedWorkflowRunEnded(
            run_key=_parse_run_key(payload['run_key'], subject, detail),
            subject=subject,
            detail=detail,
        )
    if cls_name == 'RunLimitFull':
        return RunLimitFull(limit=_req_str(payload['limit']), max_open=_req_int(payload['max_open']), subject=subject, detail=detail)
    if cls_name == 'CommandNotAllowedInState':
        return CommandNotAllowedInState(state=_parse_state_code(payload['state']), subject=subject, detail=detail)
    if cls_name == 'SignalBufferFull':
        return SignalBufferFull(buffer_limit=_req_int(payload['buffer_limit']), subject=subject, detail=detail)
    if cls_name == 'StepLimitReached':
        return StepLimitReached(steps=_req_int(payload['steps']), subject=subject, detail=detail)
    if cls_name == 'ApplyRefused':
        return ApplyRefused(cause=_parse_apply_cause(payload['cause'], subject, detail), subject=subject, detail=detail)
    if cls_name == 'OutcomeUnknown':
        return _decode_outcome_unknown(payload['lost_call'], subject, detail, lost_decoder=lost_decoder)
    if cls_name == 'OutcomeUnknowable':
        return OutcomeUnknowable(run_ids=_parse_runs_to_reconcile(payload['run_ids']), subject=subject, detail=detail)
    return _decode_payload_refusal_part2(cls_name, payload, subject, detail)


def _decode_payload_refusal_part2(
    cls_name: str,
    payload: Mapping[str, object],
    subject: RefusalSubject,
    detail: str,
) -> Refusal:
    if cls_name == 'CallerTransactionFailed':
        return CallerTransactionFailed(cause=_parse_caller_cause(payload['cause']), subject=subject, detail=detail)
    if cls_name == 'RerunSourceIsChild':
        return RerunSourceIsChild(root=_parse_wf_id(payload['root']), subject=subject, detail=detail)
    if cls_name == 'NewSegmentWithOpenSteps':
        return NewSegmentWithOpenSteps(open_steps=_req_int(payload['open_steps']), subject=subject, detail=detail)
    if cls_name == 'VersionMoveDropsBufferedSignal':
        return VersionMoveDropsBufferedSignal(signal=_req_str(payload['signal']), subject=subject, detail=detail)
    if cls_name == 'FireTimeTakenByAnotherRun':
        return FireTimeTakenByAnotherRun(run=_parse_run_id(payload['run']), subject=subject, detail=detail)
    if cls_name == 'BatchItemRefused':
        return BatchItemRefused(
            item=_req_int(payload['item']),
            cause=_parse_batch_cause(payload['cause'], subject, detail),
            subject=subject,
            detail=detail,
        )
    if cls_name == 'BatchItemRunLimitFull':
        return BatchItemRunLimitFull(
            item=_req_int(payload['item']),
            limit=_req_str(payload['limit']),
            subject=subject,
            detail=detail,
        )
    if cls_name == 'QuarantineNotCurrent':
        return QuarantineNotCurrent(current=_parse_current_quarantine(payload['current']), subject=subject, detail=detail)
    if cls_name == 'FeedGap':
        return FeedGap(lowest_position=_parse_feed_gap_pos(payload['lowest_position']), subject=subject, detail=detail)
    if cls_name == 'WorkerAlreadyDeclaredDead':
        return WorkerAlreadyDeclaredDead(dead_at=_parse_micros_dt(payload['dead_at']), subject=subject, detail=detail)
    if cls_name == 'SignalAlreadyReplied':
        return SignalAlreadyReplied(replied_at=_parse_micros_dt(payload['replied_at']), subject=subject, detail=detail)
    if cls_name == 'KeyRunEnding':
        return KeyRunEnding(run=_parse_wf_id(payload['run']), subject=subject, detail=detail)
    if cls_name == 'KeyRunEndedInsideWindow':
        return KeyRunEndedInsideWindow(
            ended_run=_parse_wf_id(payload['ended_run']),
            window_ends_at=_parse_micros_dt(payload['window_ends_at']),
            subject=subject,
            detail=detail,
        )
    if cls_name == 'KeyRunEndedKeyKeptForever':
        return KeyRunEndedKeyKeptForever(ended_run=_parse_wf_id(payload['ended_run']), subject=subject, detail=detail)
    raise WireDecodeError(f'unknown refusal class {cls_name!r}')


def _decode_subject(call_text: str, raw_target: dict[str, object] | None) -> RefusalSubject:
    call = CallName(call_text)
    if raw_target is None:
        return RefusalSubject(call=call, target=None)
    kind = _req_str(raw_target.get('kind'))
    if kind == 'run':
        return RefusalSubject(call=call, target=_parse_run_id(raw_target['run']))
    if kind == 'named':
        return RefusalSubject(call=call, target=_parse_named_target(raw_target['named']))
    if kind == 'schema_versions':
        return RefusalSubject(call=call, target=_parse_schema_versions(raw_target))
    raise WireDecodeError(f'unknown refusal subject target kind {kind!r}')


def _parse_run_id(raw: object) -> TaskRunId | WorkflowRunId:
    d = _req_dict(raw)
    kind = _req_str(d.get('kind'))
    uid = uuid.UUID(_req_str(d.get('id')))
    if kind == 'task':
        return TaskRunId._from_uuid(uid)
    if kind == 'workflow':
        return WorkflowRunId._from_uuid(uid)
    raise WireDecodeError(f'unknown run id kind {kind!r}')


def _parse_wf_id(raw: object) -> WorkflowRunId:
    return WorkflowRunId._from_uuid(uuid.UUID(_req_str(raw)))


def _parse_schema_versions(raw: dict[str, object]) -> SchemaVersions:
    oldest_served = raw.get('oldest_served')
    return SchemaVersions(
        found=_req_int(raw.get('found')),
        build=_req_int(raw.get('build')),
        oldest_served=None if oldest_served is None else _req_int(oldest_served),
    )


def _parse_named_target(raw: object) -> NamedTarget:
    d = _req_dict(raw)
    return NamedTarget(kind=NameKind(_req_str(d.get('name_kind'))), name=_req_str(d.get('name')))


def _parse_micros_dt(raw: object) -> datetime:
    return _EPOCH + timedelta(microseconds=_req_int(raw))


def _parse_state_code(raw: object) -> TaskRunStateCode | WorkflowRunStateCode:
    d = _req_dict(raw)
    run_kind = _req_str(d.get('run_kind'))
    state = _req_str(d.get('state'))
    if run_kind == 'task':
        return TaskRunStateCode(state)
    if run_kind == 'workflow':
        return WorkflowRunStateCode(state)
    raise WireDecodeError(f'unknown state run_kind {run_kind!r}')


def _parse_run_key(raw: object, subject: RefusalSubject, detail: str) -> str | ValueErased | None:
    d = _req_dict(raw)
    kind = _req_str(d.get('kind'))
    if kind == 'keyed':
        return _req_str(d.get('key'))
    if kind == 'unkeyed':
        return None
    if kind == 'erased':
        return ValueErased(subject=subject, detail=detail)
    raise WireDecodeError(f'unknown run_key kind {kind!r}')


def _parse_apply_cause(raw: object, subject: RefusalSubject, detail: str) -> DeployError | InvalidCall:
    d = _req_dict(raw)
    cls_name = _req_str(d.get('class'))
    code = RefusalCode(_req_str(d.get('code')))
    if cls_name == 'Deploy':
        return DeployError(code=cast('Any', code), subject=subject, detail=detail)
    if cls_name == 'InvalidCall':
        return InvalidCall(code=cast('Any', code), field=_req_str(d.get('field')), subject=subject, detail=detail)
    raise WireDecodeError(f'unknown apply cause class {cls_name!r}')


def _parse_batch_cause(raw: object, subject: RefusalSubject, detail: str) -> KeyConflict | InvalidCall:
    d = _req_dict(raw)
    cls_name = _req_str(d.get('class'))
    if cls_name == 'KeyConflict':
        return KeyConflict(existing=_parse_run_id(d['existing']), subject=subject, detail=detail)
    if cls_name == 'InvalidCall':
        code = RefusalCode(_req_str(d.get('code')))
        return InvalidCall(code=cast('Any', code), field=_req_str(d.get('field')), subject=subject, detail=detail)
    raise WireDecodeError(f'unknown batch cause class {cls_name!r}')


def _parse_caller_cause(raw: object) -> Any:
    d = _req_dict(raw)
    return RefusalCode(_req_str(d.get('code')))


def _decode_outcome_unknown(
    raw: object,
    subject: RefusalSubject,
    detail: str,
    *,
    lost_decoder: Callable[[object], Any] | None,
) -> OutcomeUnknown[Any, Any]:
    d = _req_dict(raw)
    runs_raw = d.get('new_runs')
    if not isinstance(runs_raw, list):
        raise WireDecodeError('lost_call.new_runs must be list')
    new_runs = tuple(_parse_run_id(item) for item in cast('list[object]', runs_raw))
    text = _req_str(d.get('text'))
    return OutcomeUnknown(
        new_runs=new_runs,
        text=text,
        subject=subject,
        detail=detail,
        decoder=lost_decoder,
    )


def _parse_runs_to_reconcile(raw: object) -> tuple[TaskRunId | WorkflowRunId, ...]:
    d = _req_dict(raw)
    kind = _req_str(d.get('kind'))
    if kind == 'no_run_exists':
        return ()
    if kind == 'runs':
        runs_raw = d.get('runs')
        if not isinstance(runs_raw, list):
            raise WireDecodeError('run_ids.runs must be list')
        return tuple(_parse_run_id(item) for item in cast('list[object]', runs_raw))
    raise WireDecodeError(f'unknown run_ids kind {kind!r}')


def _parse_current_quarantine(raw: object) -> QuarantineId | None:
    d = _req_dict(raw)
    kind = _req_str(d.get('kind'))
    if kind == 'no_quarantine':
        return None
    if kind == 'quarantine':
        seq = int(_req_str(d.get('quarantine_id')))
        return QuarantineId._from_parts(seq, None)
    raise WireDecodeError(f'unknown current quarantine kind {kind!r}')


def _parse_feed_gap_pos(raw: object) -> FeedPosition:
    d = _req_dict(raw)
    text = _req_str(d.get('text'))
    parsed = FeedPosition.parse(text)
    if isinstance(parsed, Ok):
        return parsed.value
    raise WireDecodeError(f'invalid FeedGap lowest_position {text!r}')


def _req_dict(raw: object) -> dict[str, object]:
    if not isinstance(raw, dict):
        raise WireDecodeError(f'expected dict, got {type(raw).__name__}')
    return cast('dict[str, object]', raw)


def _req_str(raw: object) -> str:
    if not isinstance(raw, str):
        raise WireDecodeError(f'expected str, got {type(raw).__name__}')
    return raw


def _req_int(raw: object) -> int:
    if isinstance(raw, bool) or not isinstance(raw, int):
        raise WireDecodeError(f'expected int, got {type(raw).__name__}')
    return raw
