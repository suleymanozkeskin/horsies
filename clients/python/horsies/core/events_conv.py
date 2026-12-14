"""Exhaustive converter from generated `_catalog.events` notices to v9 public event dataclasses."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone
from typing import Final, Literal, assert_never, cast

from horsies._catalog import events as ev
from horsies._catalog.catalog import WorkflowStateChangeCause
from horsies._results import (
    HorsiesDefect,
    RefusalCode,
)
from horsies._runs import (
    AttemptSupersededEvent,
    BuiltInCode,
    CancelCause,
    ChildProcessIncidentEvent,
    ChildStepReleasedEvent,
    CommandAppliedEvent,
    DeadlineCause,
    DeclaredErrorCode,
    DroppedByRetention,
    DuplicateInboxItemDroppedEvent,
    EndHookNotStartedEvent,
    EndHookOf,
    EndRequestedEvent,
    FeedEvent,
    FireRefused,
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
    WorkflowFailureCause,
    WorkflowRunEndedEvent,
    WorkflowRunEvent,
    WorkflowRunId,
    WorkflowRunQuarantinedEvent,
    WorkflowRunStartedEvent,
    WorkflowRunStateChangedEvent,
    WorkflowRunStateCode,
)

_EPOCH: Final[datetime] = datetime(1970, 1, 1, tzinfo=timezone.utc)
_CANCEL_VALUES: Final[frozenset[str]] = frozenset(c.value for c in CancelCause)
_DEADLINE_VALUES: Final[frozenset[str]] = frozenset(c.value for c in DeadlineCause)


def decode_feed_event_json(raw_json: str) -> FeedEvent:
    """Decode a JSON string from `on_notice` into a v9 `FeedEvent`."""
    try:
        parsed: object = json.loads(raw_json)
    except json.JSONDecodeError as err:
        raise HorsiesDefect('events.decode', f'invalid notice JSON: {err}') from err
    return decode_feed_event_raw(parsed)


def decode_feed_event_raw(raw_wire: object) -> FeedEvent:
    """Decode a raw JSON wire event (from `read_feed` or `on_notice`) into a v9 `FeedEvent`."""
    decoded = ev.decode_event(raw_wire)
    if isinstance(decoded, ev.FeedNotice):
        return _convert_feed_event(decoded.event)
    raise HorsiesDefect('events.decode', f'unexpected event decode result: {decoded!r}')


def decode_workflow_run_event_raw(raw_wire: object) -> WorkflowRunEvent:
    """Decode a raw JSON wire notice from `read_history` into a v9 `WorkflowRunEvent`."""
    decoded = ev.decode_event(raw_wire)
    if isinstance(decoded, ev.FeedNotice) and isinstance(decoded.event, ev.FeedEventNoticeWorkflowRun):
        return _convert_workflow_notice(decoded.event.event)
    raise HorsiesDefect('events.decode', f'expected workflow run history event, got {decoded!r}')


def convert_state_change_cause(cause: WorkflowStateChangeCause) -> StateChangeCause:
    """Translate core `WorkflowStateChangeCause` to v9 `StateChangeCause`."""
    if cause is WorkflowStateChangeCause.ENDING_BY_RUN_LIMIT_REFUSAL_AT_ARRIVAL:
        return StateChangeCause.REFUSED_BY_RUN_LIMIT
    return StateChangeCause(cause.value)


def decode_origin_dict(raw: dict[str, object]) -> Origin:
    """Decode a bridge origin dict (`CoreAttempt` / `CoreDurableContext`) into a v9 `Origin`."""
    kind = str(raw.get('kind', 'SENT_BY_CALLER'))
    if kind in ('SENT_BY_CALLER', 'NO_LONGER_STORED'):
        return SentByCaller()
    if kind == 'SCHEDULED_FIRE':
        fire_us = raw.get('fire_time_us')
        fire_at = _EPOCH + timedelta(microseconds=fire_us) if isinstance(fire_us, int) else _EPOCH
        return ScheduledFire(schedule=str(raw.get('schedule', '')), fire_time=fire_at)
    if kind == 'SENT_BY_RUN':
        run_id_str = str(raw['run_id'])
        run_kind = raw.get('run_kind', 'WORKFLOW')
        uid = uuid.UUID(run_id_str)
        run_id: WorkflowRunId | TaskRunId = (
            TaskRunId._from_uuid(uid) if run_kind == 'TASK' else WorkflowRunId._from_uuid(uid)
        )
        step = raw.get('step')
        return SentByRun(run=run_id, step=step if isinstance(step, int) else None)
    if kind == 'RERUN_OF':
        src_str = str(raw['source_id'])
        src_kind = raw.get('source_kind', 'WORKFLOW')
        uid = uuid.UUID(src_str)
        src_id: TaskRunId | WorkflowRunId = (
            TaskRunId._from_uuid(uid) if src_kind == 'TASK' else WorkflowRunId._from_uuid(uid)
        )
        return RerunOf(source=src_id)
    if kind == 'END_HOOK_OF':
        uid = uuid.UUID(str(raw['run_id']))
        step = raw.get('step')
        return EndHookOf(run=WorkflowRunId._from_uuid(uid), step=step if isinstance(step, int) else None)
    raise HorsiesDefect('origin.decode', f'unknown origin kind {kind!r}')


def _convert_feed_event(notice: ev.FeedEventNotice) -> FeedEvent:
    from horsies._definitions import ExecutionKind

    match notice:
        case ev.FeedEventNoticeTaskRun(event=task_ev):
            return _convert_task_notice(task_ev)
        case ev.FeedEventNoticeWorkflowRun(event=wf_ev):
            return _convert_workflow_notice(wf_ev)
        case ev.FeedEventNoticeChildProcessIncident():
            suspects: tuple[SuspectGroup, ...] | DroppedByRetention
            match notice.suspects:
                case ev.IncidentSuspectsNoticeDroppedByRetention():
                    suspects = DroppedByRetention()
                case ev.IncidentSuspectsNoticeGroups(groups=groups):
                    suspects = tuple(_convert_suspect_group(g) for g in groups)
                case _:
                    assert_never(notice.suspects)
            exit_val = notice.exit_value.value if isinstance(notice.exit_value, ev.OptionalCountPresent) else None
            return ChildProcessIncidentEvent(
                incident_id=notice.incident_id,
                worker=WorkerId._from_int(notice.worker_id),
                execution_mode=ExecutionKind(notice.execution_mode),
                exit_kind=notice.exit_kind,
                exit_value=exit_val,
                suspect_count=notice.suspect_count,
                suspects=suspects,
            )
        case ev.FeedEventNoticeScheduleFireRefused():
            fire_code = cast(
                'Literal[RefusalCode.ID_RANGE_CLOSED, RefusalCode.RUN_LIMIT_FULL, RefusalCode.QUEUE_NOT_SERVED_FOR_TASK_MODE, RefusalCode.VALUE_OVER_REGISTERED_LIMIT, RefusalCode.FIRE_TIME_TAKEN_BY_ANOTHER_RUN]',
                RefusalCode(notice.code),
            )
            return ScheduleFireRefusedEvent(
                schedule=notice.schedule,
                fire=FireRefused(
                    fire_time=notice.fire_time,
                    code=fire_code,
                    skipped_before=notice.skipped_before,
                ),
            )
        case _:
            assert_never(notice)


def _convert_suspect_group(group: ev.SuspectGroupNotice) -> SuspectGroup:
    match group:
        case ev.SuspectGroupNoticeTaskRuns():
            return SuspectGroup(
                name=group.name,
                workflow_version=None,
                count=group.count,
                already_suspects=group.already_suspects,
                runs=tuple(TaskRunId._from_uuid(u) for u in group.runs),
            )
        case ev.SuspectGroupNoticeWorkflowRuns():
            return SuspectGroup(
                name=group.name,
                workflow_version=group.version,
                count=group.count,
                already_suspects=group.already_suspects,
                runs=tuple(WorkflowRunId._from_uuid(u) for u in group.runs),
            )
        case _:
            assert_never(group)


def _convert_task_notice(notice: ev.TaskRunNotice) -> TaskRunSentEvent | TaskRunEndedEvent | AttemptSupersededEvent:
    match notice:
        case ev.TaskRunNoticeSent():
            return TaskRunSentEvent(
                run=TaskRunId._from_uuid(notice.run),
                task_name=notice.task_name,
                origin=_convert_origin_notice(notice.origin, is_task=True),
            )
        case ev.TaskRunNoticeEnded():
            return TaskRunEndedEvent(
                run=TaskRunId._from_uuid(notice.run),
                end=notice.end,
                cause=_convert_task_end_cause(notice.cause),
            )
        case ev.TaskRunNoticeAttemptSuperseded():
            code_val: BuiltInCode | DeclaredErrorCode
            if isinstance(notice.code, ev.FailureFieldKnown):
                code_val = _convert_failure_notice(notice.code.value)
            else:
                code_val = BuiltInCode.UNHANDLED_EXCEPTION
            return AttemptSupersededEvent(
                run=TaskRunId._from_uuid(notice.run),
                attempt=notice.attempt,
                code=code_val,
            )
        case _:
            assert_never(notice)


def _convert_workflow_notice(notice: ev.WorkflowRunNotice) -> WorkflowRunEvent:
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
                signal=_unwrap_name(notice.signal),
                delivery=SignalDelivery(notice.delivery),
            )
        case ev.WorkflowRunNoticeEndRequested():
            return EndRequestedEvent(
                run=run_id,
                window_ends_at=_unwrap_time(notice.window_ends_at),
                reason=notice.reason,
            )
        case ev.WorkflowRunNoticeSignalConsumed():
            return SignalConsumedEvent(
                run=run_id,
                signal=_unwrap_name(notice.signal),
                step=_unwrap_step(notice.step),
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
            state = notice.state.value if isinstance(notice.state, ev.StateFieldKnown) else WorkflowRunStateCode.ACTIVE
            return WorkflowRunStateChangedEvent(
                run=run_id,
                state=state,
                cause=convert_state_change_cause(notice.cause),
            )
        case ev.WorkflowRunNoticeQuarantined():
            return WorkflowRunQuarantinedEvent(
                run=run_id,
                quarantine_id=QuarantineId._from_parts(notice.quarantine_seq, notice.run),
                reason=notice.reason,
                since=notice.since,
            )
        case ev.WorkflowRunNoticeCommandApplied():
            reason = notice.reason.value if isinstance(notice.reason, ev.OptionalReasonPresent) else ''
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
                hook=_unwrap_hook_num(notice.hook),
                code=notice.cause,
            )
        case ev.WorkflowRunNoticeStepRecorded():
            kind = StepKind(notice.kind.value) if isinstance(notice.kind, ev.StepKindFieldKnown) else StepKind.TASK
            return StepRecordedEvent(
                run=run_id,
                step=_unwrap_step(notice.step),
                kind=kind,
                state=StepStateCode(notice.state),
            )
        case ev.WorkflowRunNoticeChildStepReleased():
            return ChildStepReleasedEvent(
                run=run_id,
                step=_unwrap_step(notice.step),
                child=WorkflowRunId._from_uuid(_unwrap_run(notice.child)),
            )
        case ev.WorkflowRunNoticeSignalNotConsumedAtEnd():
            return SignalNotConsumedAtEndEvent(run=run_id, signal=_unwrap_name(notice.signal))
        case ev.WorkflowRunNoticeDuplicateInboxItemDropped():
            return DuplicateInboxItemDroppedEvent(run=run_id, item_kind=notice.item_kind)
        case ev.WorkflowRunNoticeVersionMoved():
            return VersionMovedEvent(run=run_id, version=_unwrap_small(notice.version))
        case ev.WorkflowRunNoticeVersionMoveRefused():
            return VersionMoveRefusedEvent(run=run_id, version=_unwrap_small(notice.version), detail=notice.detail)
        case _:
            assert_never(notice)


def _convert_origin_notice(origin: ev.OriginNotice, *, is_task: bool) -> Origin:
    match origin:
        case ev.OriginNoticeSentByCaller():
            return SentByCaller()
        case ev.OriginNoticeScheduledFire():
            return ScheduledFire(schedule=_unwrap_name(origin.schedule), fire_time=_unwrap_time(origin.fire_time))
        case ev.OriginNoticeSentByRun():
            step = _unwrap_opt_step(origin.step)
            uid = _unwrap_run(origin.run)
            run_ref: WorkflowRunId | TaskRunId = WorkflowRunId._from_uuid(uid)
            return SentByRun(run=run_ref, step=step)
        case ev.OriginNoticeRerunOf():
            uid = _unwrap_run(origin.source)
            src: TaskRunId | WorkflowRunId = TaskRunId._from_uuid(uid) if is_task else WorkflowRunId._from_uuid(uid)
            return RerunOf(source=src)
        case ev.OriginNoticeEndHookOf():
            return EndHookOf(run=WorkflowRunId._from_uuid(_unwrap_run(origin.run)), step=_unwrap_opt_step(origin.step))
        case _:
            assert_never(origin)


def _convert_task_end_cause(
    cause: ev.TaskEndCauseNotice,
) -> BuiltInCode | CancelCause | DeadlineCause | DeclaredErrorCode | StoppedAtStopRequest | None:
    match cause:
        case ev.TaskEndCauseNoticeNoCause():
            return None
        case ev.TaskEndCauseNoticeBuiltIn(code=c):
            return c
        case ev.TaskEndCauseNoticeCancel(cause=c):
            return c
        case ev.TaskEndCauseNoticeStoppedAtStopRequest():
            return StoppedAtStopRequest()
        case ev.TaskEndCauseNoticeDeadline(cause=c):
            return c
        case ev.TaskEndCauseNoticeDeclaredError(code=c):
            return DeclaredErrorCode(code=c)
        case _:
            assert_never(cause)


def _convert_workflow_end_cause(
    cause: ev.WorkflowEndCauseNotice,
) -> BuiltInCode | WorkflowFailureCause | CancelCause | DeadlineCause | DeclaredErrorCode | None:
    match cause:
        case ev.WorkflowEndCauseNoticeNoCause():
            return None
        case ev.WorkflowEndCauseNoticeBuiltIn(code=c):
            return c
        case ev.WorkflowEndCauseNoticeDeclaredError(code=c):
            return DeclaredErrorCode(code=c)
        case ev.WorkflowEndCauseNoticeWorkflowFailure(cause=c):
            return c
        case ev.WorkflowEndCauseNoticeStored(cause=stored):
            val = convert_state_change_cause(stored).value
            if val in _CANCEL_VALUES:
                return CancelCause(val)
            if val in _DEADLINE_VALUES:
                return DeadlineCause(val)
            return None
        case _:
            assert_never(cause)


def _convert_failure_notice(notice: ev.FailureNotice) -> BuiltInCode | DeclaredErrorCode:
    match notice:
        case ev.FailureNoticeBuiltIn(code=c):
            return c
        case ev.FailureNoticeDeclaredError(code=c):
            return DeclaredErrorCode(code=c)
        case _:
            assert_never(notice)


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


def _unwrap_name(field: ev.NameField) -> str:
    return field.value if isinstance(field, ev.NameFieldKnown) else ''


def _unwrap_time(field: ev.TimeField) -> datetime:
    return field.value if isinstance(field, ev.TimeFieldKnown) else _EPOCH


def _unwrap_run(field: ev.RunField) -> uuid.UUID:
    return field.value if isinstance(field, ev.RunFieldKnown) else uuid.UUID(int=0)


def _unwrap_step(field: ev.StepField) -> int:
    return field.value if isinstance(field, ev.StepFieldKnown) else 0


def _unwrap_opt_step(field: ev.OptionalStepField) -> int | None:
    if isinstance(field, ev.OptionalStepFieldKnown) and isinstance(field.value, ev.OptionalStepPresent):
        return field.value.value
    return None


def _unwrap_hook_num(field: ev.HookNumberField) -> int:
    return field.value if isinstance(field, ev.HookNumberFieldKnown) else 0


def _unwrap_small(field: ev.SmallNumberField) -> int:
    return field.value if isinstance(field, ev.SmallNumberFieldKnown) else 0
