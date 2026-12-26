"""Direct decoder from wire event arrays to v9 public event dataclasses."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import inspect
import uuid
from datetime import datetime, timedelta, timezone
from typing import Final, Literal, cast

import horsies._core as _core
from horsies._catalog.catalog import (
    ChildProcessExitKind,
    ExecutionKind,
    RunEndKind,
    WakeUpEndCode,
    WorkflowCommand,
    WorkflowRunStateCode,
    WorkflowStateChangeCause,
)
from horsies._reasons import (
    BuiltInCode,
    CallName,
    CancelCause,
    DeadlineCause,
    DeployCode,
    HorsiesDefect,
    InvalidCallCode,
    QuarantineReason,
    WorkflowFailureCause,
)
from horsies._runs import (
    AttemptSupersededEvent,
    ChildProcessIncidentEvent,
    ChildProcessIncidentId,
    ChildStepReleasedEvent,
    CommandAppliedEvent,
    DeclaredErrorCode,
    DroppedByRetention,
    DuplicateInboxItemDroppedEvent,
    EndHookNotStartedEvent,
    EndHookOf,
    EndRequestedEvent,
    EndRequestReasonErased,
    FeedEvent,
    FireRefusalCode,
    FireRefused,
    HeldCallDefinition,
    HeldCallDefinitionNotNamed,
    HeldCallDefinitionNotRegistered,
    HeldCallNotReadable,
    HeldCallRefusalCode,
    HeldCallRefusedEvent,
    HeldCallRun,
    HeldCallRunsOfBatch,
    HeldCallTask,
    HeldCallWorkflow,
    HeldCallWorkflowOfAnyVersion,
    Origin,
    QuarantineId,
    RerunOf,
    ScheduledFire,
    ScheduleFireRefusedEvent,
    SentByCaller,
    SentByRun,
    SignalAcceptedEvent,
    SignalConsumedEvent,
    SignalDelivery,
    SignalNotConsumedAtEndEvent,
    StateChangeCause,
    StepKind,
    StepRecordedEvent,
    StepStateCode,
    StoppedAtStopRequest,
    SuspectGroup,
    TaskRunEndedEvent,
    TaskRunId,
    TaskRunSentEvent,
    VersionMovedEvent,
    VersionMoveRefusedEvent,
    WakeUpEndedEvent,
    WorkerId,
    WorkflowRunEndedEvent,
    WorkflowRunEvent,
    WorkflowRunId,
    WorkflowRunQuarantinedEvent,
    WorkflowRunStartedEvent,
    WorkflowRunStateChangedEvent,
)
from horsies.core.bridge_dict import BridgeDict
from horsies.core.wire_fields import required_field

_EPOCH: Final[datetime] = datetime(1970, 1, 1, tzinfo=timezone.utc)

_STEP_KIND_BY_WIRE: Final[dict[str, StepKind]] = {
    'QUEUED_TASK': StepKind.TASK,
    'DATABASE_TASK': StepKind.DATABASE_STEP,
    'CHILD_WORKFLOW': StepKind.CHILD,
    'SIGNAL_REPLY': StepKind.REPLY,
    'INLINE_TASK': StepKind.INLINE_TASK,
    'SLEEP': StepKind.SLEEP,
    'SIGNAL_WAIT': StepKind.SIGNAL_WAIT,
    'RECORDED_COMMAND': StepKind.RECORDED_COMMAND,
    'PUBLISHED_VALUE': StepKind.PUBLISHED_VALUE,
    'RECORDED_VALUE': StepKind.RECORDED_VALUE,
    'RECORDED_READ': StepKind.RECORDED_READ,
    'SIGNAL_OR_START': StepKind.SIGNAL_OR_START,
    'WAIT_FOR_FIRST': StepKind.WAIT_FOR_FIRST,
    'WAIT_FOR_ALL': StepKind.WAIT_FOR_ALL,
    'STOP_STEPS': StepKind.STOP_STEPS,
    'SIGNAL': StepKind.SIGNAL,
    'JOIN': StepKind.JOIN,
    'SEND': StepKind.SEND,
    'START': StepKind.START,
}

_HOOK_NOT_STARTED_CODES: Final[frozenset[str]] = frozenset({
    'DEPTH_LIMIT_REACHED',
    'RUN_LIMIT_FULL',
    'TARGET_IS_NOT_A_QUEUED_TASK',
})

_INBOX_ITEM_KINDS: Final[frozenset[str]] = frozenset({
    'STEP_ENDED',
    'SIGNAL_ARRIVED',
    'CHILD_ENDED',
    'COMMAND',
    'OTHER_RUN_CHANGED',
    'REPLY_ARRIVED',
})

_HELD_CALL_REASONS: Final[frozenset[str]] = frozenset({
    'KEY_CONFLICT',
    'RUN_LIMIT_FULL',
    'ID_RANGE_CLOSED',
    'VALUE_ERASED',
    'RERUN_REFUSED_SOURCE_COMPLETED',
    'RERUN_REFUSED_SOURCE_NOT_ENDED',
    'RERUN_SOURCE_IS_CHILD',
    'RUN_NOT_FOUND',
    'RUN_DROPPED_BY_RETENTION',
    'RUN_NOT_FOUND_MAY_STILL_COMMIT',
    'RUN_OF_ANOTHER_DEFINITION',
    'RUN_ALREADY_ENDED',
    'SIGNAL_REFUSED_WORKFLOW_RUN_ENDING',
    'SIGNAL_BUFFER_FULL',
    'SIGNAL_DEDUP_KEY_CONFLICT',
    'KEY_RUN_ENDING',
    'KEY_RUN_ENDED_INSIDE_WINDOW',
    'KEY_RUN_ENDED_KEY_KEPT_FOREVER',
    'RUN_ID_TAKEN',
    'CALL_NOT_READABLE',
})


def _bad_event(detail: str) -> HorsiesDefect:
    return HorsiesDefect('events.decode', detail)


def _as_variant(raw: object, name: str) -> list[object]:
    if not isinstance(raw, list):
        raise _bad_event(f'{name}: expected JSON array, got {type(raw).__name__}')
    items = cast('list[object]', raw)
    if not items or not isinstance(items[0], str):
        raise _bad_event(f'{name}: expected variant tag string at index 0')
    return items


def _check_len(items: list[object], expected_fields: int, name: str) -> None:
    if len(items) != expected_fields + 1:
        raise _bad_event(f'{name}: expected {expected_fields} fields, got {len(items) - 1}')


def _req_str(val: object, where: str) -> str:
    if not isinstance(val, str):
        raise _bad_event(f'{where}: expected str, got {type(val).__name__}')
    return val


def _req_int(val: object, where: str) -> int:
    if isinstance(val, bool) or not isinstance(val, int):
        raise _bad_event(f'{where}: expected int, got {type(val).__name__}')
    return val


def _req_uuid(val: object, where: str) -> uuid.UUID:
    text = _req_str(val, where)
    try:
        return uuid.UUID(text)
    except ValueError as err:
        raise _bad_event(f'{where}: invalid UUID {text!r}') from err


def _req_time(val: object, where: str) -> datetime:
    nanos = _req_int(val, where)
    return _EPOCH + timedelta(microseconds=nanos // 1000)


def _opt_int(raw: object, where: str) -> int | None:
    items = _as_variant(raw, where)
    tag = items[0]
    if tag == 'Absent':
        _check_len(items, 0, f'{where}.Absent')
        return None
    if tag == 'Present':
        _check_len(items, 1, f'{where}.Present')
        return _req_int(items[1], f'{where}.Present.value')
    raise _bad_event(f'{where}: unknown tag {tag!r}')


def _opt_str(raw: object, where: str) -> str | None:
    items = _as_variant(raw, where)
    tag = items[0]
    if tag == 'Absent':
        _check_len(items, 0, f'{where}.Absent')
        return None
    if tag == 'Present':
        _check_len(items, 1, f'{where}.Present')
        return _req_str(items[1], f'{where}.Present.value')
    raise _bad_event(f'{where}: unknown tag {tag!r}')


def _opt_exit_kind(raw: object, where: str) -> ChildProcessExitKind | None:
    items = _as_variant(raw, where)
    tag = items[0]
    if tag == 'Absent':
        _check_len(items, 0, f'{where}.Absent')
        return None
    if tag == 'Present':
        _check_len(items, 1, f'{where}.Present')
        return ChildProcessExitKind(_req_str(items[1], f'{where}.Present.value'))
    raise _bad_event(f'{where}: unknown tag {tag!r}')


def _decode_run_ref(raw: object, where: str) -> TaskRunId | WorkflowRunId:
    items = _as_variant(raw, where)
    tag = items[0]
    _check_len(items, 1, f'{where}.{tag}')
    if tag == 'Task':
        return TaskRunId._from_uuid(_req_uuid(items[1], f'{where}.Task.id'))
    if tag == 'Workflow':
        return WorkflowRunId._from_uuid(_req_uuid(items[1], f'{where}.Workflow.id'))
    raise _bad_event(f'{where}: unknown run ref tag {tag!r}')


def _decode_origin_wire(raw: object) -> Origin:
    items = _as_variant(raw, 'OriginNotice')
    tag = items[0]
    if tag == 'SentByCaller':
        _check_len(items, 0, 'OriginNotice.SentByCaller')
        return SentByCaller()
    if tag == 'ScheduledFire':
        _check_len(items, 2, 'OriginNotice.ScheduledFire')
        return ScheduledFire(
            schedule=_req_str(items[1], 'OriginNotice.ScheduledFire.schedule'),
            fire_time=_req_time(items[2], 'OriginNotice.ScheduledFire.fire_time'),
        )
    if tag == 'SentByRun':
        _check_len(items, 2, 'OriginNotice.SentByRun')
        return SentByRun(
            run=_decode_run_ref(items[1], 'OriginNotice.SentByRun.run'),
            step=_opt_int(items[2], 'OriginNotice.SentByRun.step'),
        )
    if tag == 'RerunOf':
        _check_len(items, 1, 'OriginNotice.RerunOf')
        return RerunOf(source=_decode_run_ref(items[1], 'OriginNotice.RerunOf.source'))
    if tag == 'EndHookOf':
        _check_len(items, 2, 'OriginNotice.EndHookOf')
        return EndHookOf(
            run=WorkflowRunId._from_uuid(_req_uuid(items[1], 'OriginNotice.EndHookOf.run')),
            step=_opt_int(items[2], 'OriginNotice.EndHookOf.step'),
        )
    raise _bad_event(f'OriginNotice: unknown tag {tag!r}')


def _decode_failure_wire(raw: object) -> BuiltInCode | DeclaredErrorCode:
    items = _as_variant(raw, 'FailureNotice')
    tag = items[0]
    _check_len(items, 1, f'FailureNotice.{tag}')
    if tag == 'BuiltIn':
        return BuiltInCode(_req_str(items[1], 'FailureNotice.BuiltIn.code'))
    if tag == 'DeclaredError':
        return DeclaredErrorCode(code=_req_str(items[1], 'FailureNotice.DeclaredError.code'))
    raise _bad_event(f'FailureNotice: unknown tag {tag!r}')


def _decode_task_end_cause_wire(
    raw: object,
) -> BuiltInCode | CancelCause | DeadlineCause | DeclaredErrorCode | StoppedAtStopRequest | None:
    items = _as_variant(raw, 'TaskEndCauseNotice')
    tag = items[0]
    if tag == 'NoCause':
        _check_len(items, 0, 'TaskEndCauseNotice.NoCause')
        return None
    if tag == 'StoppedAtStopRequest':
        _check_len(items, 0, 'TaskEndCauseNotice.StoppedAtStopRequest')
        return StoppedAtStopRequest()
    _check_len(items, 1, f'TaskEndCauseNotice.{tag}')
    val = _req_str(items[1], f'TaskEndCauseNotice.{tag}')
    if tag == 'BuiltIn':
        return BuiltInCode(val)
    if tag == 'Cancel':
        return CancelCause(val)
    if tag == 'Deadline':
        return DeadlineCause(val)
    if tag == 'DeclaredError':
        return DeclaredErrorCode(code=val)
    raise _bad_event(f'TaskEndCauseNotice: unknown tag {tag!r}')


def _decode_workflow_end_cause_wire(
    raw: object,
) -> BuiltInCode | WorkflowFailureCause | CancelCause | DeadlineCause | DeclaredErrorCode | None:
    items = _as_variant(raw, 'WorkflowEndCauseNotice')
    tag = items[0]
    if tag == 'NoCause':
        _check_len(items, 0, 'WorkflowEndCauseNotice.NoCause')
        return None
    _check_len(items, 1, f'WorkflowEndCauseNotice.{tag}')
    val = _req_str(items[1], f'WorkflowEndCauseNotice.{tag}')
    if tag == 'BuiltIn':
        return BuiltInCode(val)
    if tag == 'DeclaredError':
        return DeclaredErrorCode(code=val)
    if tag == 'WorkflowFailure':
        return WorkflowFailureCause(val)
    if tag == 'Cancel':
        return CancelCause(val)
    if tag == 'Deadline':
        return DeadlineCause(val)
    raise _bad_event(f'WorkflowEndCauseNotice: unknown tag {tag!r}')


def _decode_command_issuer_wire(raw: object) -> WorkflowRunId | TaskRunId | None:
    items = _as_variant(raw, 'CommandNotice')
    tag = items[0]
    if tag == 'NoCommand':
        _check_len(items, 0, 'CommandNotice.NoCommand')
        return None
    if tag != 'Command':
        raise _bad_event(f'CommandNotice: unknown tag {tag!r}')
    _check_len(items, 2, 'CommandNotice.Command')
    issuer = _as_variant(items[2], 'CommandIssuerNotice')
    itag = issuer[0]
    if itag == 'Operator':
        _check_len(issuer, 0, 'CommandIssuerNotice.Operator')
        return None
    if itag == 'TaskRun':
        _check_len(issuer, 1, 'CommandIssuerNotice.TaskRun')
        return TaskRunId._from_uuid(_req_uuid(issuer[1], 'CommandIssuerNotice.TaskRun.task_run'))
    if itag == 'DurableRun':
        _check_len(issuer, 2, 'CommandIssuerNotice.DurableRun')
        return WorkflowRunId._from_uuid(_req_uuid(issuer[1], 'CommandIssuerNotice.DurableRun.workflow_run'))
    raise _bad_event(f'CommandIssuerNotice: unknown tag {itag!r}')


def _decode_end_request_reason_wire(raw: object) -> str | EndRequestReasonErased:
    items = _as_variant(raw, 'EndRequestReasonNotice')
    tag = items[0]
    if tag == 'Given':
        _check_len(items, 1, 'EndRequestReasonNotice.Given')
        return _req_str(items[1], 'EndRequestReasonNotice.Given.value')
    if tag == 'Erased':
        _check_len(items, 0, 'EndRequestReasonNotice.Erased')
        return EndRequestReasonErased()
    raise _bad_event(f'EndRequestReasonNotice: unknown tag {tag!r}')


def _decode_suspect_group_wire(raw: object) -> SuspectGroup:
    items = _as_variant(raw, 'SuspectGroupNotice')
    tag = items[0]
    if tag == 'TaskRuns':
        _check_len(items, 4, 'SuspectGroupNotice.TaskRuns')
        raw_runs = items[4]
        if not isinstance(raw_runs, list):
            raise _bad_event('SuspectGroupNotice.TaskRuns.runs: expected list')
        return SuspectGroup(
            name=_req_str(items[1], 'SuspectGroupNotice.TaskRuns.name'),
            workflow_version=None,
            count=_req_int(items[2], 'SuspectGroupNotice.TaskRuns.count'),
            already_suspects=_req_int(items[3], 'SuspectGroupNotice.TaskRuns.already_suspects'),
            runs=tuple(TaskRunId._from_uuid(_req_uuid(u, 'SuspectGroupNotice.TaskRuns.runs')) for u in cast('list[object]', raw_runs)),
        )
    if tag == 'WorkflowRuns':
        _check_len(items, 5, 'SuspectGroupNotice.WorkflowRuns')
        raw_runs = items[5]
        if not isinstance(raw_runs, list):
            raise _bad_event('SuspectGroupNotice.WorkflowRuns.runs: expected list')
        return SuspectGroup(
            name=_req_str(items[1], 'SuspectGroupNotice.WorkflowRuns.name'),
            workflow_version=_req_int(items[2], 'SuspectGroupNotice.WorkflowRuns.version'),
            count=_req_int(items[3], 'SuspectGroupNotice.WorkflowRuns.count'),
            already_suspects=_req_int(items[4], 'SuspectGroupNotice.WorkflowRuns.already_suspects'),
            runs=tuple(WorkflowRunId._from_uuid(_req_uuid(u, 'SuspectGroupNotice.WorkflowRuns.runs')) for u in cast('list[object]', raw_runs)),
        )
    raise _bad_event(f'SuspectGroupNotice: unknown tag {tag!r}')


def _decode_held_call_run_wire(raw: object) -> HeldCallRun:
    items = _as_variant(raw, 'HeldCallRunNotice')
    tag = items[0]
    if tag == 'Run':
        _check_len(items, 1, 'HeldCallRunNotice.Run')
        return _decode_run_ref(items[1], 'HeldCallRunNotice.Run.run')
    if tag == 'RunsOfBatch':
        _check_len(items, 0, 'HeldCallRunNotice.RunsOfBatch')
        return HeldCallRunsOfBatch()
    if tag == 'NotReadable':
        _check_len(items, 0, 'HeldCallRunNotice.NotReadable')
        return HeldCallNotReadable()
    raise _bad_event(f'HeldCallRunNotice: unknown tag {tag!r}')


def _decode_held_call_definition_wire(raw: object) -> HeldCallDefinition:
    items = _as_variant(raw, 'HeldCallDefinitionNotice')
    tag = items[0]
    if tag == 'Task':
        _check_len(items, 1, 'HeldCallDefinitionNotice.Task')
        return HeldCallTask(name=_req_str(items[1], 'HeldCallDefinitionNotice.Task.name'))
    if tag == 'Workflow':
        _check_len(items, 2, 'HeldCallDefinitionNotice.Workflow')
        return HeldCallWorkflow(
            name=_req_str(items[1], 'HeldCallDefinitionNotice.Workflow.name'),
            version=_req_int(items[2], 'HeldCallDefinitionNotice.Workflow.version'),
        )
    if tag == 'WorkflowOfAnyVersion':
        _check_len(items, 1, 'HeldCallDefinitionNotice.WorkflowOfAnyVersion')
        return HeldCallWorkflowOfAnyVersion(name=_req_str(items[1], 'HeldCallDefinitionNotice.WorkflowOfAnyVersion.name'))
    if tag == 'NotRegistered':
        _check_len(items, 1, 'HeldCallDefinitionNotice.NotRegistered')
        return HeldCallDefinitionNotRegistered(name=_req_str(items[1], 'HeldCallDefinitionNotice.NotRegistered.name'))
    if tag == 'NotNamed':
        _check_len(items, 0, 'HeldCallDefinitionNotice.NotNamed')
        return HeldCallDefinitionNotNamed()
    if tag == 'NotReadable':
        _check_len(items, 0, 'HeldCallDefinitionNotice.NotReadable')
        return HeldCallNotReadable()
    raise _bad_event(f'HeldCallDefinitionNotice: unknown tag {tag!r}')


def _decode_held_call_refusal_wire(raw: object) -> HeldCallRefusalCode | DeployCode | InvalidCallCode:
    items = _as_variant(raw, 'HeldCallRefusalNotice')
    tag = items[0]
    _check_len(items, 1, f'HeldCallRefusalNotice.{tag}')
    code = _req_str(items[1], f'HeldCallRefusalNotice.{tag}.code')
    if tag == 'Reason':
        if code not in _HELD_CALL_REASONS:
            raise _bad_event(f'HeldCallRefusalNotice.Reason: unknown code {code!r}')
        # SAFETY: `code in _HELD_CALL_REASONS` verified membership in the `HeldCallRefusalCode` literal union.
        return cast('HeldCallRefusalCode', code)
    if tag == 'Deploy':
        return DeployCode(code)
    if tag == 'InvalidCall':
        return InvalidCallCode(code)
    raise _bad_event(f'HeldCallRefusalNotice: unknown tag {tag!r}')


def _decode_task_notice_wire(raw: object) -> TaskRunSentEvent | TaskRunEndedEvent | AttemptSupersededEvent:
    items = _as_variant(raw, 'TaskRunNotice')
    tag = items[0]
    if tag == 'Sent':
        _check_len(items, 3, 'TaskRunNotice.Sent')
        return TaskRunSentEvent(
            run=TaskRunId._from_uuid(_req_uuid(items[1], 'TaskRunNotice.Sent.run')),
            task_name=_req_str(items[2], 'TaskRunNotice.Sent.task_name'),
            origin=_decode_origin_wire(items[3]),
        )
    if tag == 'Ended':
        _check_len(items, 3, 'TaskRunNotice.Ended')
        return TaskRunEndedEvent(
            run=TaskRunId._from_uuid(_req_uuid(items[1], 'TaskRunNotice.Ended.run')),
            end=RunEndKind(_req_str(items[2], 'TaskRunNotice.Ended.end')),
            cause=_decode_task_end_cause_wire(items[3]),
        )
    if tag == 'AttemptSuperseded':
        _check_len(items, 4, 'TaskRunNotice.AttemptSuperseded')
        return AttemptSupersededEvent(
            run=TaskRunId._from_uuid(_req_uuid(items[1], 'TaskRunNotice.AttemptSuperseded.run')),
            attempt=_req_int(items[2], 'TaskRunNotice.AttemptSuperseded.attempt'),
            code=_decode_failure_wire(items[4]),
        )
    raise _bad_event(f'TaskRunNotice: unknown tag {tag!r}')


def _decode_workflow_notice_wire(raw: object) -> WorkflowRunEvent:
    items = _as_variant(raw, 'WorkflowRunNotice')
    tag = items[0]
    if tag == 'Started':
        _check_len(items, 4, 'WorkflowRunNotice.Started')
        return WorkflowRunStartedEvent(
            run=WorkflowRunId._from_uuid(_req_uuid(items[1], 'WorkflowRunNotice.Started.run')),
            workflow_name=_req_str(items[2], 'WorkflowRunNotice.Started.workflow_name'),
            workflow_version=_req_int(items[3], 'WorkflowRunNotice.Started.workflow_version'),
            origin=_decode_origin_wire(items[4]),
        )
    if tag == 'SignalAccepted':
        _check_len(items, 3, 'WorkflowRunNotice.SignalAccepted')
        return SignalAcceptedEvent(
            run=WorkflowRunId._from_uuid(_req_uuid(items[1], 'WorkflowRunNotice.SignalAccepted.run')),
            signal=_req_str(items[2], 'WorkflowRunNotice.SignalAccepted.signal'),
            delivery=SignalDelivery(_req_str(items[3], 'WorkflowRunNotice.SignalAccepted.delivery')),
        )
    if tag == 'EndRequested':
        _check_len(items, 3, 'WorkflowRunNotice.EndRequested')
        return EndRequestedEvent(
            run=WorkflowRunId._from_uuid(_req_uuid(items[1], 'WorkflowRunNotice.EndRequested.run')),
            window_ends_at=_req_time(items[2], 'WorkflowRunNotice.EndRequested.window_ends_at'),
            reason=_decode_end_request_reason_wire(items[3]),
        )
    if tag == 'SignalConsumed':
        _check_len(items, 4, 'WorkflowRunNotice.SignalConsumed')
        return SignalConsumedEvent(
            run=WorkflowRunId._from_uuid(_req_uuid(items[1], 'WorkflowRunNotice.SignalConsumed.run')),
            signal=_req_str(items[2], 'WorkflowRunNotice.SignalConsumed.signal'),
            step=_req_int(items[4], 'WorkflowRunNotice.SignalConsumed.step'),
        )
    if tag == 'WakeUpEnded':
        _check_len(items, 9, 'WorkflowRunNotice.WakeUpEnded')
        return WakeUpEndedEvent(
            run=WorkflowRunId._from_uuid(_req_uuid(items[1], 'WorkflowRunNotice.WakeUpEnded.run')),
            worker=WorkerId._from_int(_req_int(items[5], 'WorkflowRunNotice.WakeUpEnded.worker_id')),
            generation=_req_int(items[2], 'WorkflowRunNotice.WakeUpEnded.generation'),
            began_at=_req_time(items[3], 'WorkflowRunNotice.WakeUpEnded.began_at'),
            ended_at=_req_time(items[4], 'WorkflowRunNotice.WakeUpEnded.ended_at'),
            steps_recorded=_req_int(items[6], 'WorkflowRunNotice.WakeUpEnded.steps_recorded'),
            ended_how=WakeUpEndCode(_req_str(items[7], 'WorkflowRunNotice.WakeUpEnded.ended_how')),
            exit_kind=_opt_exit_kind(items[8], 'WorkflowRunNotice.WakeUpEnded.exit_kind'),
            exit_value=_opt_int(items[9], 'WorkflowRunNotice.WakeUpEnded.exit_value'),
        )
    if tag == 'Ended':
        _check_len(items, 6, 'WorkflowRunNotice.Ended')
        return WorkflowRunEndedEvent(
            run=WorkflowRunId._from_uuid(_req_uuid(items[1], 'WorkflowRunNotice.Ended.run')),
            end=RunEndKind(_req_str(items[3], 'WorkflowRunNotice.Ended.end')),
            cause=_decode_workflow_end_cause_wire(items[4]),
        )
    if tag == 'StateChanged':
        _check_len(items, 6, 'WorkflowRunNotice.StateChanged')
        return WorkflowRunStateChangedEvent(
            run=WorkflowRunId._from_uuid(_req_uuid(items[1], 'WorkflowRunNotice.StateChanged.run')),
            state=WorkflowRunStateCode(_req_str(items[4], 'WorkflowRunNotice.StateChanged.state')),
            cause=StateChangeCause(_req_str(items[3], 'WorkflowRunNotice.StateChanged.cause')),
        )
    if tag == 'Quarantined':
        _check_len(items, 4, 'WorkflowRunNotice.Quarantined')
        run_uuid = _req_uuid(items[1], 'WorkflowRunNotice.Quarantined.run')
        return WorkflowRunQuarantinedEvent(
            run=WorkflowRunId._from_uuid(run_uuid),
            quarantine_id=QuarantineId._from_parts(_req_int(items[2], 'WorkflowRunNotice.Quarantined.quarantine_seq'), run_uuid),
            reason=QuarantineReason(_req_str(items[3], 'WorkflowRunNotice.Quarantined.reason')),
            since=_req_time(items[4], 'WorkflowRunNotice.Quarantined.since'),
        )
    if tag == 'CommandApplied':
        _check_len(items, 5, 'WorkflowRunNotice.CommandApplied')
        return CommandAppliedEvent(
            run=WorkflowRunId._from_uuid(_req_uuid(items[1], 'WorkflowRunNotice.CommandApplied.run')),
            command=WorkflowCommand(_req_str(items[3], 'WorkflowRunNotice.CommandApplied.action')),
            reason=_opt_str(items[5], 'WorkflowRunNotice.CommandApplied.reason'),
            issued_by=_decode_command_issuer_wire(items[4]),
        )
    if tag == 'EndHookNotStarted':
        _check_len(items, 4, 'WorkflowRunNotice.EndHookNotStarted')
        code = _req_str(items[4], 'WorkflowRunNotice.EndHookNotStarted.cause')
        if code not in _HOOK_NOT_STARTED_CODES:
            raise _bad_event(f'WorkflowRunNotice.EndHookNotStarted.cause: unknown code {code!r}')
        return EndHookNotStartedEvent(
            run=WorkflowRunId._from_uuid(_req_uuid(items[1], 'WorkflowRunNotice.EndHookNotStarted.run')),
            step=_opt_int(items[2], 'WorkflowRunNotice.EndHookNotStarted.step'),
            hook=_req_int(items[3], 'WorkflowRunNotice.EndHookNotStarted.hook'),
            # SAFETY: `code in _HOOK_NOT_STARTED_CODES` verified membership in the literal union.
            code=cast("Literal['DEPTH_LIMIT_REACHED', 'RUN_LIMIT_FULL', 'TARGET_IS_NOT_A_QUEUED_TASK']", code),
        )
    if tag == 'StepRecorded':
        _check_len(items, 5, 'WorkflowRunNotice.StepRecorded')
        raw_kind = _req_str(items[4], 'WorkflowRunNotice.StepRecorded.kind')
        step_kind = _STEP_KIND_BY_WIRE.get(raw_kind)
        if step_kind is None:
            raise _bad_event(f'WorkflowRunNotice.StepRecorded.kind: unknown kind {raw_kind!r}')
        return StepRecordedEvent(
            run=WorkflowRunId._from_uuid(_req_uuid(items[1], 'WorkflowRunNotice.StepRecorded.run')),
            step=_req_int(items[3], 'WorkflowRunNotice.StepRecorded.step'),
            kind=step_kind,
            state=StepStateCode(_req_str(items[5], 'WorkflowRunNotice.StepRecorded.state')),
        )
    if tag == 'ChildStepReleased':
        _check_len(items, 4, 'WorkflowRunNotice.ChildStepReleased')
        return ChildStepReleasedEvent(
            run=WorkflowRunId._from_uuid(_req_uuid(items[1], 'WorkflowRunNotice.ChildStepReleased.run')),
            step=_req_int(items[3], 'WorkflowRunNotice.ChildStepReleased.step'),
            child=WorkflowRunId._from_uuid(_req_uuid(items[4], 'WorkflowRunNotice.ChildStepReleased.child')),
        )
    if tag == 'SignalNotConsumedAtEnd':
        _check_len(items, 3, 'WorkflowRunNotice.SignalNotConsumedAtEnd')
        return SignalNotConsumedAtEndEvent(
            run=WorkflowRunId._from_uuid(_req_uuid(items[1], 'WorkflowRunNotice.SignalNotConsumedAtEnd.run')),
            signal=_req_str(items[3], 'WorkflowRunNotice.SignalNotConsumedAtEnd.signal'),
        )
    if tag == 'DuplicateInboxItemDropped':
        _check_len(items, 2, 'WorkflowRunNotice.DuplicateInboxItemDropped')
        item_kind = _req_str(items[2], 'WorkflowRunNotice.DuplicateInboxItemDropped.item_kind')
        if item_kind not in _INBOX_ITEM_KINDS:
            raise _bad_event(f'WorkflowRunNotice.DuplicateInboxItemDropped.item_kind: unknown kind {item_kind!r}')
        return DuplicateInboxItemDroppedEvent(
            run=WorkflowRunId._from_uuid(_req_uuid(items[1], 'WorkflowRunNotice.DuplicateInboxItemDropped.run')),
            # SAFETY: `item_kind in _INBOX_ITEM_KINDS` verified membership in the literal union.
            item_kind=cast(
                "Literal['STEP_ENDED', 'SIGNAL_ARRIVED', 'CHILD_ENDED', 'COMMAND', 'OTHER_RUN_CHANGED', 'REPLY_ARRIVED']",
                item_kind,
            ),
        )
    if tag == 'VersionMoved':
        _check_len(items, 3, 'WorkflowRunNotice.VersionMoved')
        return VersionMovedEvent(
            run=WorkflowRunId._from_uuid(_req_uuid(items[1], 'WorkflowRunNotice.VersionMoved.run')),
            version=_req_int(items[3], 'WorkflowRunNotice.VersionMoved.version'),
        )
    if tag == 'VersionMoveRefused':
        _check_len(items, 4, 'WorkflowRunNotice.VersionMoveRefused')
        return VersionMoveRefusedEvent(
            run=WorkflowRunId._from_uuid(_req_uuid(items[1], 'WorkflowRunNotice.VersionMoveRefused.run')),
            version=_req_int(items[3], 'WorkflowRunNotice.VersionMoveRefused.version'),
            detail=_req_str(items[4], 'WorkflowRunNotice.VersionMoveRefused.detail'),
        )
    raise _bad_event(f'WorkflowRunNotice: unknown tag {tag!r}')


def _decode_feed_event_notice_wire(raw: object) -> FeedEvent:
    items = _as_variant(raw, 'FeedEventNotice')
    tag = items[0]
    if tag == 'TaskRun':
        _check_len(items, 1, 'FeedEventNotice.TaskRun')
        return _decode_task_notice_wire(items[1])
    if tag == 'WorkflowRun':
        _check_len(items, 1, 'FeedEventNotice.WorkflowRun')
        return _decode_workflow_notice_wire(items[1])
    if tag == 'ChildProcessIncident':
        _check_len(items, 8, 'FeedEventNotice.ChildProcessIncident')
        suspects_items = _as_variant(items[8], 'IncidentSuspectsNotice')
        stag = suspects_items[0]
        suspects: tuple[SuspectGroup, ...] | DroppedByRetention
        if stag == 'DroppedByRetention':
            _check_len(suspects_items, 0, 'IncidentSuspectsNotice.DroppedByRetention')
            suspects = DroppedByRetention()
        elif stag == 'Groups':
            _check_len(suspects_items, 1, 'IncidentSuspectsNotice.Groups')
            raw_groups = suspects_items[1]
            if not isinstance(raw_groups, list):
                raise _bad_event('IncidentSuspectsNotice.Groups.groups: expected list')
            suspects = tuple(_decode_suspect_group_wire(g) for g in cast('list[object]', raw_groups))
        else:
            raise _bad_event(f'IncidentSuspectsNotice: unknown tag {stag!r}')
        return ChildProcessIncidentEvent(
            incident_id=ChildProcessIncidentId._from_int(_req_int(items[1], 'ChildProcessIncident.incident_id')),
            worker=WorkerId._from_int(_req_int(items[5], 'ChildProcessIncident.worker_id')),
            execution=ExecutionKind(_req_str(items[3], 'ChildProcessIncident.execution_mode')),
            exit_kind=ChildProcessExitKind(_req_str(items[4], 'ChildProcessIncident.exit_kind')),
            exit_value=_opt_int(items[6], 'ChildProcessIncident.exit_value'),
            suspect_count=_req_int(items[7], 'ChildProcessIncident.suspect_count'),
            suspects=suspects,
        )
    if tag == 'ScheduleFireRefused':
        _check_len(items, 5, 'FeedEventNotice.ScheduleFireRefused')
        return ScheduleFireRefusedEvent(
            schedule=_req_str(items[1], 'ScheduleFireRefused.schedule'),
            fire=FireRefused(
                fire_time=_req_time(items[2], 'ScheduleFireRefused.fire_time'),
                code=FireRefusalCode(_req_str(items[3], 'ScheduleFireRefused.code')),
                skipped_before=_req_int(items[5], 'ScheduleFireRefused.skipped_before'),
            ),
        )
    if tag == 'HeldCallRefused':
        _check_len(items, 7, 'FeedEventNotice.HeldCallRefused')
        return HeldCallRefusedEvent(
            call_id=_req_uuid(items[1], 'HeldCallRefused.call'),
            verb=CallName(_req_str(items[2], 'HeldCallRefused.verb')),
            run=_decode_held_call_run_wire(items[3]),
            definition=_decode_held_call_definition_wire(items[4]),
            item=_opt_int(items[5], 'HeldCallRefused.item'),
            code=_decode_held_call_refusal_wire(items[6]),
            refused_at=_req_time(items[7], 'HeldCallRefused.refused_at'),
        )
    raise _bad_event(f'FeedEventNotice: unknown tag {tag!r}')


def decode_feed_event_json(raw_json: str) -> FeedEvent:
    """Decode a JSON string from `on_notice` into a v9 `FeedEvent`."""
    try:
        parsed: object = _core.parse_json_value(raw_json)
    except ValueError as err:
        raise HorsiesDefect('events.decode', f'invalid notice JSON: {err}') from err
    return decode_feed_event_raw(parsed)


# SAFETY: `handler` is what the caller gave to `on_notice`; this function only asks what kind of callable it is.
def notice_handler_refusal(handler: object) -> str | None:
    """Why `handler` cannot handle notices, or `None` when it can.

    A handler does its work in the call. Nothing awaits or iterates what it returns, so an `async def` function or a
    generator function would lose every notice.
    """
    if not callable(handler):
        return f'the handler is {handler!r}; it is a function that takes one FeedEvent'
    for function in (handler, handler.__call__):
        if inspect.iscoroutinefunction(function) or inspect.isgeneratorfunction(function) or inspect.isasyncgenfunction(function):
            return f'the handler {handler!r} runs nothing when it is called: it is an `async def` or a generator function; give a `def` function'
    return None


# SAFETY: `raw_wire` is the parsed JSON of a wire event, of unknown shape; the direct decoder checks every tag and field and raises `HorsiesDefect` on any mismatch.
def decode_feed_event_raw(raw_wire: object) -> FeedEvent:
    """Decode a raw JSON wire event (parsed object or JSON string from `read_feed` or `on_notice`) into a v9 `FeedEvent`."""
    if isinstance(raw_wire, str):
        return decode_feed_event_json(raw_wire)
    try:
        outer = _as_variant(raw_wire, 'AnyEvent')
        if outer[0] != 'FeedNotice':
            raise _bad_event(f'unexpected event decode result: {outer[0]!r}')
        _check_len(outer, 1, 'FeedNotice')
        return _decode_feed_event_notice_wire(outer[1])
    except ValueError as err:
        raise _bad_event(f'invalid enum value in notice: {err}') from err


# SAFETY: `raw_wire` is the parsed JSON of a wire event, of unknown shape; the direct decoder checks every tag and field and raises `HorsiesDefect` on any mismatch.
def decode_workflow_run_event_raw(raw_wire: object) -> WorkflowRunEvent:
    """Decode a raw JSON wire notice from `read_history` into a v9 `WorkflowRunEvent`."""
    try:
        outer = _as_variant(raw_wire, 'AnyEvent')
        if outer[0] != 'FeedNotice':
            raise _bad_event(f'expected workflow run history event, got {outer[0]!r}')
        _check_len(outer, 1, 'FeedNotice')
        inner = _as_variant(outer[1], 'FeedEventNotice')
        if inner[0] != 'WorkflowRun':
            raise _bad_event(f'expected workflow run history event, got {inner[0]!r}')
        _check_len(inner, 1, 'FeedEventNotice.WorkflowRun')
        return _decode_workflow_notice_wire(inner[1])
    except ValueError as err:
        raise _bad_event(f'invalid enum value in history notice: {err}') from err


def convert_state_change_cause(cause: WorkflowStateChangeCause) -> StateChangeCause:
    """Translate core `WorkflowStateChangeCause` to v9 `StateChangeCause`."""
    return StateChangeCause(cause.value)


def _origin_text(raw: BridgeDict, key: str) -> str:
    value = required_field(raw, key, 'origin.decode')
    if not isinstance(value, str):
        raise HorsiesDefect('origin.decode', f'core fact broken: the origin member {key!r} is {value!r}, not text')
    return value


def _origin_uuid(raw: BridgeDict, key: str) -> uuid.UUID:
    text = _origin_text(raw, key)
    try:
        return uuid.UUID(text)
    except ValueError as err:
        raise HorsiesDefect('origin.decode', f'core fact broken: the origin member {key!r} is {text!r}, not a UUID') from err


def _origin_step(raw: BridgeDict) -> int | None:
    value = required_field(raw, 'step', 'origin.decode')
    if value is None:
        return None
    if not isinstance(value, int) or isinstance(value, bool):
        raise HorsiesDefect('origin.decode', f'core fact broken: the origin member step is {value!r}, not an integer or null')
    return value


def _origin_run_kind(raw: BridgeDict, key: str, subject: str) -> TaskRunId | WorkflowRunId:
    text = _origin_text(raw, key)
    match text:
        case 'TASK':
            return TaskRunId._from_uuid(_origin_uuid(raw, 'run_id' if key == 'run_kind' else 'source_id'))
        case 'WORKFLOW':
            return WorkflowRunId._from_uuid(_origin_uuid(raw, 'run_id' if key == 'run_kind' else 'source_id'))
        case other:
            raise HorsiesDefect(subject, f'core fact broken: the origin member {key!r} is {other!r}, not TASK or WORKFLOW')


def decode_origin_dict(raw: BridgeDict) -> Origin:
    """Decode a bridge origin dict (`CoreAttempt` / `CoreDurableContext`) into a v9 `Origin`."""
    kind = _origin_text(raw, 'kind')
    match kind:
        case 'SENT_BY_CALLER':
            return SentByCaller()
        case 'NO_LONGER_STORED':
            raise HorsiesDefect('origin.decode', 'the core gave the origin kind NO_LONGER_STORED, which this client has no Origin form for')
        case 'SCHEDULED_FIRE':
            fire_us = required_field(raw, 'fire_time_us', 'origin.decode')
            if not isinstance(fire_us, int) or isinstance(fire_us, bool):
                raise HorsiesDefect('origin.decode', f'core fact missing: the fire time of a scheduled fire is {fire_us!r}')
            return ScheduledFire(
                schedule=_origin_text(raw, 'schedule'),
                fire_time=_EPOCH + timedelta(microseconds=fire_us),
            )
        case 'SENT_BY_RUN':
            return SentByRun(run=_origin_run_kind(raw, 'run_kind', 'origin.decode'), step=_origin_step(raw))
        case 'RERUN_OF':
            return RerunOf(source=_origin_run_kind(raw, 'source_kind', 'origin.decode'))
        case 'END_HOOK_OF':
            return EndHookOf(run=WorkflowRunId._from_uuid(_origin_uuid(raw, 'run_id')), step=_origin_step(raw))
        case _:
            raise HorsiesDefect('origin.decode', f'unknown origin kind {kind!r}')
