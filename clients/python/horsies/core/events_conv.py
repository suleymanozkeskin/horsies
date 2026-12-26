"""Direct decoder from wire event arrays to v9 public event dataclasses."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import inspect
import uuid
from datetime import datetime, timedelta, timezone
from typing import Final, Literal, assert_never, cast

import horsies._catalog.events as ev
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


_NANOS_PER_MICROSECOND: Final[int] = timedelta(milliseconds=1).microseconds


def _req_time(val: object, where: str) -> datetime:
    nanos = _req_int(val, where)
    return _EPOCH + timedelta(microseconds=nanos // _NANOS_PER_MICROSECOND)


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
    match items:
        case ['SentByCaller']:
            return SentByCaller()
        case ['ScheduledFire', schedule, fire_time]:
            return ScheduledFire(
                schedule=_req_str(schedule, 'OriginNotice.ScheduledFire.schedule'),
                fire_time=_req_time(fire_time, 'OriginNotice.ScheduledFire.fire_time'),
            )
        case ['SentByRun', run, step]:
            return SentByRun(
                run=_decode_run_ref(run, 'OriginNotice.SentByRun.run'),
                step=_opt_int(step, 'OriginNotice.SentByRun.step'),
            )
        case ['RerunOf', source]:
            return RerunOf(source=_decode_run_ref(source, 'OriginNotice.RerunOf.source'))
        case ['EndHookOf', run, step]:
            return EndHookOf(
                run=WorkflowRunId._from_uuid(_req_uuid(run, 'OriginNotice.EndHookOf.run')),
                step=_opt_int(step, 'OriginNotice.EndHookOf.step'),
            )
        case _:
            raise _bad_event(f'OriginNotice: invalid variant {items[0]!r}')


def _decode_failure_wire(raw: object) -> BuiltInCode | DeclaredErrorCode:
    items = _as_variant(raw, 'FailureNotice')
    match items:
        case ['BuiltIn', code]:
            return BuiltInCode(_req_str(code, 'FailureNotice.BuiltIn.code'))
        case ['DeclaredError', code]:
            return DeclaredErrorCode(code=_req_str(code, 'FailureNotice.DeclaredError.code'))
        case _:
            raise _bad_event(f'FailureNotice: invalid variant {items[0]!r}')


def _decode_task_end_cause_wire(
    raw: object,
) -> BuiltInCode | CancelCause | DeadlineCause | DeclaredErrorCode | StoppedAtStopRequest | None:
    items = _as_variant(raw, 'TaskEndCauseNotice')
    match items:
        case ['NoCause']:
            return None
        case ['StoppedAtStopRequest']:
            return StoppedAtStopRequest()
        case ['BuiltIn', code]:
            return BuiltInCode(_req_str(code, 'TaskEndCauseNotice.BuiltIn'))
        case ['Cancel', code]:
            return CancelCause(_req_str(code, 'TaskEndCauseNotice.Cancel'))
        case ['Deadline', code]:
            return DeadlineCause(_req_str(code, 'TaskEndCauseNotice.Deadline'))
        case ['DeclaredError', code]:
            return DeclaredErrorCode(code=_req_str(code, 'TaskEndCauseNotice.DeclaredError'))
        case _:
            raise _bad_event(f'TaskEndCauseNotice: invalid variant {items[0]!r}')


def _decode_workflow_end_cause_wire(
    raw: object,
) -> BuiltInCode | WorkflowFailureCause | CancelCause | DeadlineCause | DeclaredErrorCode | None:
    items = _as_variant(raw, 'WorkflowEndCauseNotice')
    match items:
        case ['NoCause']:
            return None
        case ['BuiltIn', code]:
            return BuiltInCode(_req_str(code, 'WorkflowEndCauseNotice.BuiltIn'))
        case ['DeclaredError', code]:
            return DeclaredErrorCode(code=_req_str(code, 'WorkflowEndCauseNotice.DeclaredError'))
        case ['WorkflowFailure', code]:
            return WorkflowFailureCause(_req_str(code, 'WorkflowEndCauseNotice.WorkflowFailure'))
        case ['Cancel', code]:
            return CancelCause(_req_str(code, 'WorkflowEndCauseNotice.Cancel'))
        case ['Deadline', code]:
            return DeadlineCause(_req_str(code, 'WorkflowEndCauseNotice.Deadline'))
        case _:
            raise _bad_event(f'WorkflowEndCauseNotice: invalid variant {items[0]!r}')


def _decode_command_issuer_wire(raw: object) -> WorkflowRunId | TaskRunId | None:
    items = _as_variant(raw, 'CommandNotice')
    match items:
        case ['NoCommand']:
            return None
        case ['Command', _cmd_id, raw_issuer]:
            issuer = _as_variant(raw_issuer, 'CommandIssuerNotice')
            match issuer:
                case ['Operator']:
                    return None
                case ['TaskRun', task_run]:
                    return TaskRunId._from_uuid(_req_uuid(task_run, 'CommandIssuerNotice.TaskRun.task_run'))
                case ['DurableRun', workflow_run, _step]:
                    return WorkflowRunId._from_uuid(_req_uuid(workflow_run, 'CommandIssuerNotice.DurableRun.workflow_run'))
                case _:
                    raise _bad_event(f'CommandIssuerNotice: invalid variant {issuer[0]!r}')
        case _:
            raise _bad_event(f'CommandNotice: invalid variant {items[0]!r}')


def _decode_end_request_reason_wire(raw: object) -> str | EndRequestReasonErased:
    items = _as_variant(raw, 'EndRequestReasonNotice')
    match items:
        case ['Given', value]:
            return _req_str(value, 'EndRequestReasonNotice.Given.value')
        case ['Erased']:
            return EndRequestReasonErased()
        case _:
            raise _bad_event(f'EndRequestReasonNotice: invalid variant {items[0]!r}')


def _decode_suspect_group_wire(raw: object) -> SuspectGroup:
    items = _as_variant(raw, 'SuspectGroupNotice')
    match items:
        case ['TaskRuns', name, count, already_suspects, raw_runs]:
            if not isinstance(raw_runs, list):
                raise _bad_event('SuspectGroupNotice.TaskRuns.runs: expected list')
            return SuspectGroup(
                name=_req_str(name, 'SuspectGroupNotice.TaskRuns.name'),
                workflow_version=None,
                count=_req_int(count, 'SuspectGroupNotice.TaskRuns.count'),
                already_suspects=_req_int(already_suspects, 'SuspectGroupNotice.TaskRuns.already_suspects'),
                runs=tuple(TaskRunId._from_uuid(_req_uuid(u, 'SuspectGroupNotice.TaskRuns.runs')) for u in cast('list[object]', raw_runs)),
            )
        case ['WorkflowRuns', name, version, count, already_suspects, raw_runs]:
            if not isinstance(raw_runs, list):
                raise _bad_event('SuspectGroupNotice.WorkflowRuns.runs: expected list')
            return SuspectGroup(
                name=_req_str(name, 'SuspectGroupNotice.WorkflowRuns.name'),
                workflow_version=_req_int(version, 'SuspectGroupNotice.WorkflowRuns.version'),
                count=_req_int(count, 'SuspectGroupNotice.WorkflowRuns.count'),
                already_suspects=_req_int(already_suspects, 'SuspectGroupNotice.WorkflowRuns.already_suspects'),
                runs=tuple(WorkflowRunId._from_uuid(_req_uuid(u, 'SuspectGroupNotice.WorkflowRuns.runs')) for u in cast('list[object]', raw_runs)),
            )
        case _:
            raise _bad_event(f'SuspectGroupNotice: invalid variant {items[0]!r}')


def _decode_held_call_run_wire(raw: object) -> HeldCallRun:
    items = _as_variant(raw, 'HeldCallRunNotice')
    match items:
        case ['Run', ref]:
            return _decode_run_ref(ref, 'HeldCallRunNotice.Run.run')
        case ['RunsOfBatch']:
            return HeldCallRunsOfBatch()
        case ['NotReadable']:
            return HeldCallNotReadable()
        case _:
            raise _bad_event(f'HeldCallRunNotice: invalid variant {items[0]!r}')


def _decode_held_call_definition_wire(raw: object) -> HeldCallDefinition:
    items = _as_variant(raw, 'HeldCallDefinitionNotice')
    match items:
        case ['Task', name]:
            return HeldCallTask(name=_req_str(name, 'HeldCallDefinitionNotice.Task.name'))
        case ['Workflow', name, version]:
            return HeldCallWorkflow(
                name=_req_str(name, 'HeldCallDefinitionNotice.Workflow.name'),
                version=_req_int(version, 'HeldCallDefinitionNotice.Workflow.version'),
            )
        case ['WorkflowOfAnyVersion', name]:
            return HeldCallWorkflowOfAnyVersion(name=_req_str(name, 'HeldCallDefinitionNotice.WorkflowOfAnyVersion.name'))
        case ['NotRegistered', name]:
            return HeldCallDefinitionNotRegistered(name=_req_str(name, 'HeldCallDefinitionNotice.NotRegistered.name'))
        case ['NotNamed']:
            return HeldCallDefinitionNotNamed()
        case ['NotReadable']:
            return HeldCallNotReadable()
        case _:
            raise _bad_event(f'HeldCallDefinitionNotice: invalid variant {items[0]!r}')


def _decode_held_call_refusal_wire(raw: object) -> HeldCallRefusalCode | DeployCode | InvalidCallCode:
    items = _as_variant(raw, 'HeldCallRefusalNotice')
    match items:
        case ['Reason', raw_code]:
            code = _req_str(raw_code, 'HeldCallRefusalNotice.Reason.code')
            if code not in _HELD_CALL_REASONS:
                raise _bad_event(f'HeldCallRefusalNotice.Reason: unknown code {code!r}')
            # SAFETY: `code in _HELD_CALL_REASONS` verified membership in the `HeldCallRefusalCode` literal union.
            return cast('HeldCallRefusalCode', code)
        case ['Deploy', raw_code]:
            return DeployCode(_req_str(raw_code, 'HeldCallRefusalNotice.Deploy.code'))
        case ['InvalidCall', raw_code]:
            return InvalidCallCode(_req_str(raw_code, 'HeldCallRefusalNotice.InvalidCall.code'))
        case _:
            raise _bad_event(f'HeldCallRefusalNotice: invalid variant {items[0]!r}')


def _decode_task_notice_wire(raw: object) -> TaskRunSentEvent | TaskRunEndedEvent | AttemptSupersededEvent:
    items = _as_variant(raw, 'TaskRunNotice')
    match items:
        case ['Sent', run, task_name, origin]:
            return TaskRunSentEvent(
                run=TaskRunId._from_uuid(_req_uuid(run, 'TaskRunNotice.Sent.run')),
                task_name=_req_str(task_name, 'TaskRunNotice.Sent.task_name'),
                origin=_decode_origin_wire(origin),
            )
        case ['Ended', run, end, cause]:
            return TaskRunEndedEvent(
                run=TaskRunId._from_uuid(_req_uuid(run, 'TaskRunNotice.Ended.run')),
                end=RunEndKind(_req_str(end, 'TaskRunNotice.Ended.end')),
                cause=_decode_task_end_cause_wire(cause),
            )
        case ['AttemptSuperseded', run, attempt, _worker, code]:
            return AttemptSupersededEvent(
                run=TaskRunId._from_uuid(_req_uuid(run, 'TaskRunNotice.AttemptSuperseded.run')),
                attempt=_req_int(attempt, 'TaskRunNotice.AttemptSuperseded.attempt'),
                code=_decode_failure_wire(code),
            )
        case _:
            raise _bad_event(f'TaskRunNotice: invalid variant {items[0]!r}')


def _decode_workflow_notice_wire(raw: object) -> WorkflowRunEvent:
    items = _as_variant(raw, 'WorkflowRunNotice')
    match items:
        case ['Started', run, workflow_name, workflow_version, origin]:
            return WorkflowRunStartedEvent(
                run=WorkflowRunId._from_uuid(_req_uuid(run, 'WorkflowRunNotice.Started.run')),
                workflow_name=_req_str(workflow_name, 'WorkflowRunNotice.Started.workflow_name'),
                workflow_version=_req_int(workflow_version, 'WorkflowRunNotice.Started.workflow_version'),
                origin=_decode_origin_wire(origin),
            )
        case ['SignalAccepted', run, signal, delivery]:
            return SignalAcceptedEvent(
                run=WorkflowRunId._from_uuid(_req_uuid(run, 'WorkflowRunNotice.SignalAccepted.run')),
                signal=_req_str(signal, 'WorkflowRunNotice.SignalAccepted.signal'),
                delivery=SignalDelivery(_req_str(delivery, 'WorkflowRunNotice.SignalAccepted.delivery')),
            )
        case ['EndRequested', run, window_ends_at, reason]:
            return EndRequestedEvent(
                run=WorkflowRunId._from_uuid(_req_uuid(run, 'WorkflowRunNotice.EndRequested.run')),
                window_ends_at=_req_time(window_ends_at, 'WorkflowRunNotice.EndRequested.window_ends_at'),
                reason=_decode_end_request_reason_wire(reason),
            )
        case ['SignalConsumed', run, signal, _seq, step]:
            return SignalConsumedEvent(
                run=WorkflowRunId._from_uuid(_req_uuid(run, 'WorkflowRunNotice.SignalConsumed.run')),
                signal=_req_str(signal, 'WorkflowRunNotice.SignalConsumed.signal'),
                step=_req_int(step, 'WorkflowRunNotice.SignalConsumed.step'),
            )
        case ['WakeUpEnded', run, generation, began_at, ended_at, worker_id, steps_recorded, ended_how, exit_kind, exit_value]:
            return WakeUpEndedEvent(
                run=WorkflowRunId._from_uuid(_req_uuid(run, 'WorkflowRunNotice.WakeUpEnded.run')),
                worker=WorkerId._from_int(_req_int(worker_id, 'WorkflowRunNotice.WakeUpEnded.worker_id')),
                generation=_req_int(generation, 'WorkflowRunNotice.WakeUpEnded.generation'),
                began_at=_req_time(began_at, 'WorkflowRunNotice.WakeUpEnded.began_at'),
                ended_at=_req_time(ended_at, 'WorkflowRunNotice.WakeUpEnded.ended_at'),
                steps_recorded=_req_int(steps_recorded, 'WorkflowRunNotice.WakeUpEnded.steps_recorded'),
                ended_how=WakeUpEndCode(_req_str(ended_how, 'WorkflowRunNotice.WakeUpEnded.ended_how')),
                exit_kind=_opt_exit_kind(exit_kind, 'WorkflowRunNotice.WakeUpEnded.exit_kind'),
                exit_value=_opt_int(exit_value, 'WorkflowRunNotice.WakeUpEnded.exit_value'),
            )
        case ['Ended', run, _seq, end, cause, _ended_at, _ver]:
            return WorkflowRunEndedEvent(
                run=WorkflowRunId._from_uuid(_req_uuid(run, 'WorkflowRunNotice.Ended.run')),
                end=RunEndKind(_req_str(end, 'WorkflowRunNotice.Ended.end')),
                cause=_decode_workflow_end_cause_wire(cause),
            )
        case ['StateChanged', run, _seq, cause, state, _at, _ver]:
            return WorkflowRunStateChangedEvent(
                run=WorkflowRunId._from_uuid(_req_uuid(run, 'WorkflowRunNotice.StateChanged.run')),
                state=WorkflowRunStateCode(_req_str(state, 'WorkflowRunNotice.StateChanged.state')),
                cause=StateChangeCause(_req_str(cause, 'WorkflowRunNotice.StateChanged.cause')),
            )
        case ['Quarantined', run, quarantine_seq, reason, since]:
            run_uuid = _req_uuid(run, 'WorkflowRunNotice.Quarantined.run')
            return WorkflowRunQuarantinedEvent(
                run=WorkflowRunId._from_uuid(run_uuid),
                quarantine_id=QuarantineId._from_parts(_req_int(quarantine_seq, 'WorkflowRunNotice.Quarantined.quarantine_seq'), run_uuid),
                reason=QuarantineReason(_req_str(reason, 'WorkflowRunNotice.Quarantined.reason')),
                since=_req_time(since, 'WorkflowRunNotice.Quarantined.since'),
            )
        case ['CommandApplied', run, _seq, action, command, reason]:
            return CommandAppliedEvent(
                run=WorkflowRunId._from_uuid(_req_uuid(run, 'WorkflowRunNotice.CommandApplied.run')),
                command=WorkflowCommand(_req_str(action, 'WorkflowRunNotice.CommandApplied.action')),
                reason=_opt_str(reason, 'WorkflowRunNotice.CommandApplied.reason'),
                issued_by=_decode_command_issuer_wire(command),
            )
        case ['EndHookNotStarted', run, step, hook, raw_cause]:
            code = _req_str(raw_cause, 'WorkflowRunNotice.EndHookNotStarted.cause')
            if code not in _HOOK_NOT_STARTED_CODES:
                raise _bad_event(f'WorkflowRunNotice.EndHookNotStarted.cause: unknown code {code!r}')
            return EndHookNotStartedEvent(
                run=WorkflowRunId._from_uuid(_req_uuid(run, 'WorkflowRunNotice.EndHookNotStarted.run')),
                step=_opt_int(step, 'WorkflowRunNotice.EndHookNotStarted.step'),
                hook=_req_int(hook, 'WorkflowRunNotice.EndHookNotStarted.hook'),
                # SAFETY: `code in _HOOK_NOT_STARTED_CODES` verified membership in the literal union.
                code=cast("Literal['DEPTH_LIMIT_REACHED', 'RUN_LIMIT_FULL', 'TARGET_IS_NOT_A_QUEUED_TASK']", code),
            )
        case ['StepRecorded', run, _seq, step, raw_kind_obj, state]:
            raw_kind = _req_str(raw_kind_obj, 'WorkflowRunNotice.StepRecorded.kind')
            step_kind = _STEP_KIND_BY_WIRE.get(raw_kind)
            if step_kind is None:
                raise _bad_event(f'WorkflowRunNotice.StepRecorded.kind: unknown kind {raw_kind!r}')
            return StepRecordedEvent(
                run=WorkflowRunId._from_uuid(_req_uuid(run, 'WorkflowRunNotice.StepRecorded.run')),
                step=_req_int(step, 'WorkflowRunNotice.StepRecorded.step'),
                kind=step_kind,
                state=StepStateCode(_req_str(state, 'WorkflowRunNotice.StepRecorded.state')),
            )
        case ['ChildStepReleased', run, _seq, step, child]:
            return ChildStepReleasedEvent(
                run=WorkflowRunId._from_uuid(_req_uuid(run, 'WorkflowRunNotice.ChildStepReleased.run')),
                step=_req_int(step, 'WorkflowRunNotice.ChildStepReleased.step'),
                child=WorkflowRunId._from_uuid(_req_uuid(child, 'WorkflowRunNotice.ChildStepReleased.child')),
            )
        case ['SignalNotConsumedAtEnd', run, _seq, signal]:
            return SignalNotConsumedAtEndEvent(
                run=WorkflowRunId._from_uuid(_req_uuid(run, 'WorkflowRunNotice.SignalNotConsumedAtEnd.run')),
                signal=_req_str(signal, 'WorkflowRunNotice.SignalNotConsumedAtEnd.signal'),
            )
        case ['DuplicateInboxItemDropped', run, raw_item_kind]:
            item_kind = _req_str(raw_item_kind, 'WorkflowRunNotice.DuplicateInboxItemDropped.item_kind')
            if item_kind not in _INBOX_ITEM_KINDS:
                raise _bad_event(f'WorkflowRunNotice.DuplicateInboxItemDropped.item_kind: unknown kind {item_kind!r}')
            return DuplicateInboxItemDroppedEvent(
                run=WorkflowRunId._from_uuid(_req_uuid(run, 'WorkflowRunNotice.DuplicateInboxItemDropped.run')),
                # SAFETY: `item_kind in _INBOX_ITEM_KINDS` verified membership in the literal union.
                item_kind=cast(
                    "Literal['STEP_ENDED', 'SIGNAL_ARRIVED', 'CHILD_ENDED', 'COMMAND', 'OTHER_RUN_CHANGED', 'REPLY_ARRIVED']",
                    item_kind,
                ),
            )
        case ['VersionMoved', run, _seq, version]:
            return VersionMovedEvent(
                run=WorkflowRunId._from_uuid(_req_uuid(run, 'WorkflowRunNotice.VersionMoved.run')),
                version=_req_int(version, 'WorkflowRunNotice.VersionMoved.version'),
            )
        case ['VersionMoveRefused', run, _seq, version, detail]:
            return VersionMoveRefusedEvent(
                run=WorkflowRunId._from_uuid(_req_uuid(run, 'WorkflowRunNotice.VersionMoveRefused.run')),
                version=_req_int(version, 'WorkflowRunNotice.VersionMoveRefused.version'),
                detail=_req_str(detail, 'WorkflowRunNotice.VersionMoveRefused.detail'),
            )
        case _:
            raise _bad_event(f'WorkflowRunNotice: invalid variant {items[0]!r}')


def _decode_feed_event_notice_wire(raw: object) -> FeedEvent:
    items = _as_variant(raw, 'FeedEventNotice')
    match items:
        case ['TaskRun', inner]:
            return _decode_task_notice_wire(inner)
        case ['WorkflowRun', inner]:
            return _decode_workflow_notice_wire(inner)
        case ['ChildProcessIncident', incident_id, _at, execution_mode, exit_kind, worker_id, exit_value, suspect_count, raw_suspects]:
            suspects_items = _as_variant(raw_suspects, 'IncidentSuspectsNotice')
            suspects: tuple[SuspectGroup, ...] | DroppedByRetention
            match suspects_items:
                case ['DroppedByRetention']:
                    suspects = DroppedByRetention()
                case ['Groups', raw_groups]:
                    if not isinstance(raw_groups, list):
                        raise _bad_event('IncidentSuspectsNotice.Groups.groups: expected list')
                    suspects = tuple(_decode_suspect_group_wire(g) for g in cast('list[object]', raw_groups))
                case _:
                    raise _bad_event(f'IncidentSuspectsNotice: invalid variant {suspects_items[0]!r}')
            return ChildProcessIncidentEvent(
                incident_id=ChildProcessIncidentId._from_int(_req_int(incident_id, 'ChildProcessIncident.incident_id')),
                worker=WorkerId._from_int(_req_int(worker_id, 'ChildProcessIncident.worker_id')),
                execution=ExecutionKind(_req_str(execution_mode, 'ChildProcessIncident.execution_mode')),
                exit_kind=ChildProcessExitKind(_req_str(exit_kind, 'ChildProcessIncident.exit_kind')),
                exit_value=_opt_int(exit_value, 'ChildProcessIncident.exit_value'),
                suspect_count=_req_int(suspect_count, 'ChildProcessIncident.suspect_count'),
                suspects=suspects,
            )
        case ['ScheduleFireRefused', schedule, fire_time, code, _at, skipped_before]:
            return ScheduleFireRefusedEvent(
                schedule=_req_str(schedule, 'ScheduleFireRefused.schedule'),
                fire=FireRefused(
                    fire_time=_req_time(fire_time, 'ScheduleFireRefused.fire_time'),
                    code=FireRefusalCode(_req_str(code, 'ScheduleFireRefused.code')),
                    skipped_before=_req_int(skipped_before, 'ScheduleFireRefused.skipped_before'),
                ),
            )
        case ['HeldCallRefused', call_id, verb, run, definition, item, code, refused_at]:
            return HeldCallRefusedEvent(
                call_id=_req_uuid(call_id, 'HeldCallRefused.call'),
                verb=CallName(_req_str(verb, 'HeldCallRefused.verb')),
                run=_decode_held_call_run_wire(run),
                definition=_decode_held_call_definition_wire(definition),
                item=_opt_int(item, 'HeldCallRefused.item'),
                code=_decode_held_call_refusal_wire(code),
                refused_at=_req_time(refused_at, 'HeldCallRefused.refused_at'),
            )
        case _:
            raise _bad_event(f'FeedEventNotice: invalid variant {items[0]!r}')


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


def _unwrap_opt_step(field: ev.OptionalStep) -> int | None:
    if isinstance(field, ev.OptionalStepPresent):
        return field.value
    return None


def _end_request_reason(reason: ev.EndRequestReasonNotice) -> str | EndRequestReasonErased:
    match reason:
        case ev.EndRequestReasonNoticeGiven(value=text):
            return text
        case ev.EndRequestReasonNoticeErased():
            return EndRequestReasonErased()


def _convert_run_ref_notice(ref: ev.RunRefNotice) -> TaskRunId | WorkflowRunId:
    match ref:
        case ev.RunRefNoticeTask(id=u):
            return TaskRunId._from_uuid(u)
        case ev.RunRefNoticeWorkflow(id=u):
            return WorkflowRunId._from_uuid(u)
        case _:
            assert_never(ref)


def _convert_origin_notice(origin: ev.OriginNotice, *, is_task: bool) -> Origin:
    _ = is_task
    match origin:
        case ev.OriginNoticeSentByCaller():
            return SentByCaller()
        case ev.OriginNoticeScheduledFire():
            return ScheduledFire(schedule=origin.schedule, fire_time=origin.fire_time)
        case ev.OriginNoticeSentByRun():
            return SentByRun(run=_convert_run_ref_notice(origin.run), step=_unwrap_opt_step(origin.step))
        case ev.OriginNoticeRerunOf():
            return RerunOf(source=_convert_run_ref_notice(origin.source))
        case ev.OriginNoticeEndHookOf():
            return EndHookOf(run=WorkflowRunId._from_uuid(origin.run), step=_unwrap_opt_step(origin.step))
        case _:
            assert_never(origin)


def _convert_workflow_end_cause(
    cause: ev.WorkflowEndCauseNotice,
) -> BuiltInCode | WorkflowFailureCause | CancelCause | DeadlineCause | DeclaredErrorCode | None:
    match cause:
        case ev.WorkflowEndCauseNoticeNoCause():
            return None
        case ev.WorkflowEndCauseNoticeBuiltIn(code=c):
            return BuiltInCode(c.value)
        case ev.WorkflowEndCauseNoticeDeclaredError(code=c):
            return DeclaredErrorCode(code=c)
        case ev.WorkflowEndCauseNoticeWorkflowFailure(cause=c):
            return WorkflowFailureCause(c.value)
        case ev.WorkflowEndCauseNoticeCancel(cause=c):
            return CancelCause(c.value)
        case ev.WorkflowEndCauseNoticeDeadline(cause=c):
            return DeadlineCause(c.value)
        case _:
            assert_never(cause)


def _convert_command_issuer(cmd: ev.CommandNotice) -> WorkflowRunId | TaskRunId | None:
    match cmd:
        case ev.CommandNoticeNoCommand():
            return None
        case ev.CommandNoticeCommand(issued_by=issuer):
            match issuer:
                case ev.CommandIssuerNoticeOperator():
                    return None
                case ev.CommandIssuerNoticeTaskRun(task_run=u):
                    return TaskRunId._from_uuid(u)
                case ev.CommandIssuerNoticeDurableRun(workflow_run=u):
                    return WorkflowRunId._from_uuid(u)
                case _:
                    assert_never(issuer)
        case _:
            assert_never(cmd)


def _convert_workflow_notice(notice: ev.WorkflowRunNotice) -> WorkflowRunEvent:  # pyright: ignore[reportUnusedFunction]  # SAFETY: kept for unit tests that construct generated `WorkflowRunNotice` records directly
    run_id = WorkflowRunId._from_uuid(notice.run)
    match notice:
        case ev.WorkflowRunNoticeStarted():
            return WorkflowRunStartedEvent(
                run=run_id,
                workflow_name=notice.workflow_name,
                workflow_version=notice.workflow_version,
                origin=_convert_origin_notice(notice.origin, is_task=False),
            )
        case ev.WorkflowRunNoticeSignalAccepted():
            return SignalAcceptedEvent(
                run=run_id,
                signal=notice.signal,
                delivery=SignalDelivery(notice.delivery),
            )
        case ev.WorkflowRunNoticeEndRequested():
            return EndRequestedEvent(
                run=run_id,
                window_ends_at=notice.window_ends_at,
                reason=_end_request_reason(notice.reason),
            )
        case ev.WorkflowRunNoticeSignalConsumed():
            return SignalConsumedEvent(
                run=run_id,
                signal=notice.signal,
                step=notice.step,
            )
        case ev.WorkflowRunNoticeWakeUpEnded():
            exit_kind = notice.exit_kind.value if isinstance(notice.exit_kind, ev.OptionalExitKindPresent) else None
            exit_val = notice.exit_value.value if isinstance(notice.exit_value, ev.OptionalCountPresent) else None
            return WakeUpEndedEvent(
                run=run_id,
                worker=WorkerId._from_int(notice.worker_id),
                generation=notice.generation,
                began_at=notice.began_at,
                ended_at=notice.ended_at,
                steps_recorded=notice.steps_recorded,
                ended_how=notice.ended_how,
                exit_kind=exit_kind,
                exit_value=exit_val,
            )
        case ev.WorkflowRunNoticeEnded():
            return WorkflowRunEndedEvent(
                run=run_id,
                end=notice.end,
                cause=_convert_workflow_end_cause(notice.cause),
            )
        case ev.WorkflowRunNoticeStateChanged():
            return WorkflowRunStateChangedEvent(
                run=run_id,
                state=notice.state,
                cause=convert_state_change_cause(notice.cause),
            )
        case ev.WorkflowRunNoticeQuarantined():
            return WorkflowRunQuarantinedEvent(
                run=run_id,
                quarantine_id=QuarantineId._from_parts(notice.quarantine_seq, notice.run),
                reason=QuarantineReason(notice.reason.value),
                since=notice.since,
            )
        case ev.WorkflowRunNoticeCommandApplied():
            reason = notice.reason.value if isinstance(notice.reason, ev.OptionalReasonPresent) else None
            return CommandAppliedEvent(
                run=run_id,
                command=notice.action,
                reason=reason,
                issued_by=_convert_command_issuer(notice.command),
            )
        case ev.WorkflowRunNoticeEndHookNotStarted():
            return EndHookNotStartedEvent(
                run=run_id,
                step=_unwrap_opt_step(notice.step),
                hook=notice.hook,
                code=notice.cause,
            )
        case ev.WorkflowRunNoticeStepRecorded():
            return StepRecordedEvent(
                run=run_id,
                step=notice.step,
                kind=_STEP_KIND_BY_WIRE[notice.kind],
                state=StepStateCode(notice.state),
            )
        case ev.WorkflowRunNoticeChildStepReleased():
            return ChildStepReleasedEvent(
                run=run_id,
                step=notice.step,
                child=WorkflowRunId._from_uuid(notice.child),
            )
        case ev.WorkflowRunNoticeSignalNotConsumedAtEnd():
            return SignalNotConsumedAtEndEvent(run=run_id, signal=notice.signal)
        case ev.WorkflowRunNoticeDuplicateInboxItemDropped():
            return DuplicateInboxItemDroppedEvent(run=run_id, item_kind=notice.item_kind)
        case ev.WorkflowRunNoticeVersionMoved():
            return VersionMovedEvent(run=run_id, version=notice.version)
        case ev.WorkflowRunNoticeVersionMoveRefused():
            return VersionMoveRefusedEvent(run=run_id, version=notice.version, detail=notice.detail)
        case _:
            assert_never(notice)
