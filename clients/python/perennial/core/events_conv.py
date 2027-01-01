"""Exhaustive converter from generated `_catalog.events` notices to v9 public event dataclasses."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import inspect
import json
import uuid
from datetime import datetime, timedelta, timezone
from typing import Final, assert_never

from perennial._catalog import events as ev
from perennial.core.bridge_dict import BridgeDict
from perennial.core.wire_fields import required_field
from perennial._catalog.catalog import WorkflowStateChangeCause
from perennial._reasons import (
    BuiltInCode,
    CallName,
    CancelCause,
    DeadlineCause,
    DeployCode,
    PerennialDefect,
    InvalidCallCode,
    QuarantineReason,
    WorkflowFailureCause,
)
from perennial._runs import (
    AttemptSupersededEvent,
    ChildProcessIncidentEvent,
    BlockedEventLoop,
    ChildStepKeptRunningEvent,
    CommandAppliedEvent,
    CrashedAlone,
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
    PassedMemoryLimitAlone,
    QuarantineId,
    RanWithoutCrash,
    RerunOf,
    RunsAloneCause,
    ScheduledFire,
    ScheduleFireRefusedEvent,
    SentByCaller,
    SentByRun,
    SetByOperator,
    SignalAcceptedEvent,
    SignalConsumedEvent,
    SignalDelivery,
    SignalNotConsumedAtEndEvent,
    StateChangeCause,
    StepKind,
    StepRecordedEvent,
    StepStateCode,
    StoppedAtStopRequest,
    Stuck,
    SuspectGroup,
    TaskPlacementChangedEvent,
    TaskPlacementCode,
    TaskRunEndedEvent,
    TaskRunId,
    TaskRunSentEvent,
    VersionMovedEvent,
    VersionMoveRefusedEvent,
    WakeUpEndedEvent,
    ChildProcessIncidentId,
    WorkerId,
    WorkflowFailureCause,
    WorkflowRunEndedEvent,
    WorkflowRunEvent,
    WorkflowRunId,
    WorkflowRunQuarantinedEvent,
    WorkflowRunStartedEvent,
    WorkflowRunStateChangedEvent,
)

_EPOCH: Final[datetime] = datetime(1970, 1, 1, tzinfo=timezone.utc)
_CANCEL_VALUES: Final[frozenset[str]] = frozenset(c.value for c in CancelCause)
_DEADLINE_VALUES: Final[frozenset[str]] = frozenset(c.value for c in DeadlineCause)


def decode_feed_event_json(raw_json: str) -> FeedEvent:
    """Decode a JSON string from `on_notice` into a v9 `FeedEvent`."""
    try:
        parsed: object = json.loads(raw_json)
    except json.JSONDecodeError as err:
        raise PerennialDefect('events.decode', f'invalid notice JSON: {err}') from err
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


# SAFETY: `raw_wire` is the parsed JSON of a wire event, of unknown shape; `ev.decode_event` checks every part and returns a decode result, and a result that is no notice is a defect below.
def decode_feed_event_raw(raw_wire: object) -> FeedEvent:
    """Decode a raw JSON wire event (parsed object or JSON string from `read_feed` or `on_notice`) into a v9 `FeedEvent`."""
    if isinstance(raw_wire, str):
        return decode_feed_event_json(raw_wire)
    decoded = ev.decode_event(raw_wire)
    if isinstance(decoded, ev.FeedNotice):
        return _convert_feed_event(decoded.event)
    raise PerennialDefect('events.decode', f'unexpected event decode result: {decoded!r}')


# SAFETY: `raw_wire` is the parsed JSON of a wire event, of unknown shape; `ev.decode_event` checks every part and returns a decode result, and a result that is no workflow run notice is a defect below.
def decode_workflow_run_event_raw(raw_wire: object) -> WorkflowRunEvent:
    """Decode a raw JSON wire notice from `read_history` into a v9 `WorkflowRunEvent`."""
    decoded = ev.decode_event(raw_wire)
    if isinstance(decoded, ev.FeedNotice) and isinstance(decoded.event, ev.FeedEventNoticeWorkflowRun):
        return _convert_workflow_notice(decoded.event.event)
    raise PerennialDefect('events.decode', f'expected workflow run history event, got {decoded!r}')


def convert_state_change_cause(cause: WorkflowStateChangeCause) -> StateChangeCause:
    """Translate core `WorkflowStateChangeCause` to v9 `StateChangeCause`."""
    return StateChangeCause(cause.value)


def _origin_text(raw: BridgeDict, key: str) -> str:
    value = required_field(raw, key, 'origin.decode')
    if not isinstance(value, str):
        raise PerennialDefect('origin.decode', f'core fact broken: the origin member {key!r} is {value!r}, not text')
    return value


def _origin_uuid(raw: BridgeDict, key: str) -> uuid.UUID:
    text = _origin_text(raw, key)
    try:
        return uuid.UUID(text)
    except ValueError as err:
        raise PerennialDefect('origin.decode', f'core fact broken: the origin member {key!r} is {text!r}, not a UUID') from err


def _origin_step(raw: BridgeDict) -> int | None:
    value = required_field(raw, 'step', 'origin.decode')
    if value is None:
        return None
    if not isinstance(value, int) or isinstance(value, bool):
        raise PerennialDefect('origin.decode', f'core fact broken: the origin member step is {value!r}, not an integer or null')
    return value


def _origin_run_kind(raw: BridgeDict, key: str, subject: str) -> TaskRunId | WorkflowRunId:
    text = _origin_text(raw, key)
    match text:
        case 'TASK':
            return TaskRunId._from_uuid(_origin_uuid(raw, 'run_id' if key == 'run_kind' else 'source_id'))
        case 'WORKFLOW':
            return WorkflowRunId._from_uuid(_origin_uuid(raw, 'run_id' if key == 'run_kind' else 'source_id'))
        case other:
            raise PerennialDefect(subject, f'core fact broken: the origin member {key!r} is {other!r}, not TASK or WORKFLOW')


def decode_origin_dict(raw: BridgeDict) -> Origin:
    """Decode a bridge origin dict (`CoreAttempt` / `CoreDurableContext`) into a v9 `Origin`."""
    kind = _origin_text(raw, 'kind')
    match kind:
        case 'SENT_BY_CALLER':
            return SentByCaller()
        case 'SCHEDULED_FIRE':
            fire_us = required_field(raw, 'fire_time_us', 'origin.decode')
            if not isinstance(fire_us, int) or isinstance(fire_us, bool):
                raise PerennialDefect('origin.decode', f'core fact missing: the fire time of a scheduled fire is {fire_us!r}')
            return ScheduledFire(
                schedule=_origin_text(raw, 'schedule'),
                fire_time=_EPOCH + timedelta(microseconds=fire_us),
            )
        case 'SENT_BY_RUN':
            return SentByRun(run_id=_origin_run_kind(raw, 'run_kind', 'origin.decode'), step=_origin_step(raw))
        case 'RERUN_OF':
            return RerunOf(source=_origin_run_kind(raw, 'source_kind', 'origin.decode'))
        case 'END_HOOK_OF':
            return EndHookOf(run_id=WorkflowRunId._from_uuid(_origin_uuid(raw, 'run_id')), step=_origin_step(raw))
        case _:
            raise PerennialDefect('origin.decode', f'unknown origin kind {kind!r}')


def _convert_feed_event(notice: ev.FeedEventNotice) -> FeedEvent:
    from perennial._definitions import ExecutionKind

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
                incident_id=ChildProcessIncidentId._from_int(notice.incident_id),
                worker=WorkerId._from_int(notice.worker_id),
                execution=ExecutionKind(notice.execution_mode),
                exit_kind=notice.exit_kind,
                exit_value=exit_val,
                suspect_count=notice.suspect_count,
                suspects=suspects,
            )
        case ev.FeedEventNoticeScheduleFireRefused():
            return ScheduleFireRefusedEvent(
                schedule=notice.schedule,
                fire=FireRefused(
                    fire_time=notice.fire_time,
                    code=FireRefusalCode(notice.code),
                    skipped_before=notice.skipped_before,
                ),
            )
        case ev.FeedEventNoticeHeldCallRefused():
            return HeldCallRefusedEvent(
                call_id=notice.call,
                verb=CallName(notice.verb),
                run=_held_call_run(notice.run),
                definition=_held_call_definition(notice.definition),
                item=notice.item.value if isinstance(notice.item, ev.OptionalItemPresent) else None,
                code=_held_call_refusal_code(notice.refusal),
                refused_at=notice.refused_at,
            )
        case ev.FeedEventNoticeTaskPlacementChanged():
            placement, cause = _placement_change(notice.change)
            return TaskPlacementChangedEvent(task=notice.task, placement=placement, cause=cause)
        case _:
            assert_never(notice)


def _placement_change(
    change: ev.TaskPlacementChangeNotice,
) -> tuple[TaskPlacementCode, RunsAloneCause | RanWithoutCrash]:
    match change:
        case ev.TaskPlacementChangeNoticeCrashedAlone():
            return TaskPlacementCode.RUNS_ALONE, CrashedAlone(TaskRunId._from_uuid(change.run))
        case ev.TaskPlacementChangeNoticeBlockedEventLoop():
            return TaskPlacementCode.RUNS_ALONE, BlockedEventLoop(TaskRunId._from_uuid(change.run))
        case ev.TaskPlacementChangeNoticeStuck():
            return TaskPlacementCode.RUNS_ALONE, Stuck(TaskRunId._from_uuid(change.run))
        case ev.TaskPlacementChangeNoticePassedMemoryLimitAlone():
            return TaskPlacementCode.RUNS_ALONE, PassedMemoryLimitAlone(TaskRunId._from_uuid(change.run))
        case ev.TaskPlacementChangeNoticeSetAloneByOperator():
            return TaskPlacementCode.RUNS_ALONE, SetByOperator(change.reason)
        case ev.TaskPlacementChangeNoticeRanWithoutCrash():
            return TaskPlacementCode.SHARES_PROCESS, RanWithoutCrash()
        case ev.TaskPlacementChangeNoticeSharedAgainByOperator():
            return TaskPlacementCode.SHARES_PROCESS, SetByOperator(change.reason)
        case _:
            assert_never(change)


def _held_call_run(run: ev.HeldCallRunNotice) -> HeldCallRun:
    match run:
        case ev.HeldCallRunNoticeRun(run=ref):
            return _convert_run_ref_notice(ref)
        case ev.HeldCallRunNoticeRunsOfBatch():
            return HeldCallRunsOfBatch()
        case ev.HeldCallRunNoticeNotReadable():
            return HeldCallNotReadable()
        case _:
            assert_never(run)


def _held_call_definition(definition: ev.HeldCallDefinitionNotice) -> HeldCallDefinition:
    match definition:
        case ev.HeldCallDefinitionNoticeTask(name=name):
            return HeldCallTask(name=name)
        case ev.HeldCallDefinitionNoticeWorkflow(name=name, version=version):
            return HeldCallWorkflow(name=name, version=version)
        case ev.HeldCallDefinitionNoticeWorkflowOfAnyVersion(name=name):
            return HeldCallWorkflowOfAnyVersion(name=name)
        case ev.HeldCallDefinitionNoticeNotRegistered(name=name):
            return HeldCallDefinitionNotRegistered(name=name)
        case ev.HeldCallDefinitionNoticeNotNamed():
            return HeldCallDefinitionNotNamed()
        case ev.HeldCallDefinitionNoticeNotReadable():
            return HeldCallNotReadable()
        case _:
            assert_never(definition)


def _held_call_refusal_code(
    refusal: ev.HeldCallRefusalNotice,
) -> HeldCallRefusalCode | DeployCode | InvalidCallCode:
    match refusal:
        case ev.HeldCallRefusalNoticeReason(code=reason):
            return reason
        case ev.HeldCallRefusalNoticeDeploy(code=deploy):
            return DeployCode(deploy.value)
        case ev.HeldCallRefusalNoticeInvalidCall(code=invalid):
            return InvalidCallCode(invalid.value)
        case _:
            assert_never(refusal)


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
                run_id=TaskRunId._from_uuid(notice.run),
                task_name=notice.task_name,
                origin=_convert_origin_notice(notice.origin, is_task=True),
            )
        case ev.TaskRunNoticeEnded():
            return TaskRunEndedEvent(
                run_id=TaskRunId._from_uuid(notice.run),
                end=notice.end,
                cause=_convert_task_end_cause(notice.cause),
            )
        case ev.TaskRunNoticeAttemptSuperseded():
            return AttemptSupersededEvent(
                run_id=TaskRunId._from_uuid(notice.run),
                attempt=notice.attempt,
                code=_convert_failure_notice(notice.code),
            )
        case _:
            assert_never(notice)


def _convert_workflow_notice(notice: ev.WorkflowRunNotice) -> WorkflowRunEvent:
    run_id = WorkflowRunId._from_uuid(notice.run)
    match notice:
        case ev.WorkflowRunNoticeStarted():
            return WorkflowRunStartedEvent(
                run_id=run_id,
                workflow_name=notice.workflow_name,
                workflow_version=notice.workflow_version,
                origin=_convert_origin_notice(notice.origin, is_task=False),
            )
        case ev.WorkflowRunNoticeSignalAccepted():
            return SignalAcceptedEvent(
                run_id=run_id,
                signal=notice.signal,
                delivery=SignalDelivery(notice.delivery),
            )
        case ev.WorkflowRunNoticeEndRequested():
            return EndRequestedEvent(
                run_id=run_id,
                window_ends_at=notice.window_ends_at,
                reason=_end_request_reason(notice.reason),
            )
        case ev.WorkflowRunNoticeSignalConsumed():
            return SignalConsumedEvent(
                run_id=run_id,
                signal=notice.signal,
                step=notice.step,
            )
        case ev.WorkflowRunNoticeWakeUpEnded():
            exit_kind = notice.exit_kind.value if isinstance(notice.exit_kind, ev.OptionalExitKindPresent) else None
            exit_val = notice.exit_value.value if isinstance(notice.exit_value, ev.OptionalCountPresent) else None
            return WakeUpEndedEvent(
                run_id=run_id,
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
                run_id=run_id,
                end=notice.end,
                cause=_convert_workflow_end_cause(notice.cause),
            )
        case ev.WorkflowRunNoticeStateChanged():
            return WorkflowRunStateChangedEvent(
                run_id=run_id,
                state=notice.state,
                cause=convert_state_change_cause(notice.cause),
            )
        case ev.WorkflowRunNoticeQuarantined():
            return WorkflowRunQuarantinedEvent(
                run_id=run_id,
                quarantine_id=QuarantineId._from_parts(notice.quarantine_seq, notice.run),
                reason=QuarantineReason(notice.reason.value),
                since=notice.since,
            )
        case ev.WorkflowRunNoticeCommandApplied():
            reason = notice.reason.value if isinstance(notice.reason, ev.OptionalReasonPresent) else None
            return CommandAppliedEvent(
                run_id=run_id,
                command=notice.action,
                reason=reason,
                issued_by=_convert_command_issuer(notice.command),
            )
        case ev.WorkflowRunNoticeEndHookNotStarted():
            return EndHookNotStartedEvent(
                run_id=run_id,
                step=_unwrap_opt_step(notice.step),
                hook=notice.hook,
                code=notice.cause,
            )
        case ev.WorkflowRunNoticeStepRecorded():
            return StepRecordedEvent(
                run_id=run_id,
                step=notice.step,
                kind=_convert_step_kind_notice(notice.kind),
                state=StepStateCode(notice.state),
            )
        case ev.WorkflowRunNoticeChildStepKeptRunning():
            return ChildStepKeptRunningEvent(
                run_id=run_id,
                step=notice.step,
                child=WorkflowRunId._from_uuid(notice.child),
            )
        case ev.WorkflowRunNoticeSignalNotConsumedAtEnd():
            return SignalNotConsumedAtEndEvent(run_id=run_id, signal=notice.signal)
        case ev.WorkflowRunNoticeDuplicateInboxItemDropped():
            return DuplicateInboxItemDroppedEvent(run_id=run_id, item_kind=notice.item_kind)
        case ev.WorkflowRunNoticeVersionMoved():
            return VersionMovedEvent(run_id=run_id, version=notice.version)
        case ev.WorkflowRunNoticeVersionMoveRefused():
            return VersionMoveRefusedEvent(run_id=run_id, version=notice.version, detail=notice.detail)
        case _:
            assert_never(notice)


def _convert_run_ref_notice(ref: ev.RunRefNotice) -> TaskRunId | WorkflowRunId:
    match ref:
        case ev.RunRefNoticeTask(id=u):
            return TaskRunId._from_uuid(u)
        case ev.RunRefNoticeWorkflow(id=u):
            return WorkflowRunId._from_uuid(u)
        case _:
            assert_never(ref)


def _convert_step_kind_notice(kind: ev.StepKindNotice) -> StepKind:
    match kind:
        case 'QUEUED_TASK':
            return StepKind.TASK
        case 'DATABASE_TASK':
            return StepKind.DATABASE_STEP
        case 'CHILD_WORKFLOW':
            return StepKind.CHILD
        case 'SIGNAL_REPLY':
            return StepKind.REPLY
        case 'INLINE_TASK':
            return StepKind.INLINE_TASK
        case 'SLEEP':
            return StepKind.SLEEP
        case 'SIGNAL_WAIT':
            return StepKind.SIGNAL_WAIT
        case 'RECORDED_COMMAND':
            return StepKind.RECORDED_COMMAND
        case 'PUBLISHED_VALUE':
            return StepKind.PUBLISHED_VALUE
        case 'RECORDED_VALUE':
            return StepKind.RECORDED_VALUE
        case 'RECORDED_READ':
            return StepKind.RECORDED_READ
        case 'SIGNAL_OR_START':
            return StepKind.SIGNAL_OR_START
        case 'WAIT_FOR_FIRST':
            return StepKind.WAIT_FOR_FIRST
        case 'WAIT_FOR_ALL':
            return StepKind.WAIT_FOR_ALL
        case 'STOP_STEPS':
            return StepKind.STOP_STEPS
        case 'SIGNAL':
            return StepKind.SIGNAL
        case 'JOIN':
            return StepKind.JOIN
        case 'SEND':
            return StepKind.SEND
        case 'START':
            return StepKind.START
        case _:
            assert_never(kind)


def _convert_origin_notice(origin: ev.OriginNotice, *, is_task: bool) -> Origin:
    _ = is_task
    match origin:
        case ev.OriginNoticeSentByCaller():
            return SentByCaller()
        case ev.OriginNoticeScheduledFire():
            return ScheduledFire(schedule=origin.schedule, fire_time=origin.fire_time)
        case ev.OriginNoticeSentByRun():
            return SentByRun(run_id=_convert_run_ref_notice(origin.run), step=_unwrap_opt_step(origin.step))
        case ev.OriginNoticeRerunOf():
            return RerunOf(source=_convert_run_ref_notice(origin.source))
        case ev.OriginNoticeEndHookOf():
            return EndHookOf(run_id=WorkflowRunId._from_uuid(origin.run), step=_unwrap_opt_step(origin.step))
        case _:
            assert_never(origin)


def _convert_task_end_cause(
    cause: ev.TaskEndCauseNotice,
) -> BuiltInCode | CancelCause | DeadlineCause | DeclaredErrorCode | StoppedAtStopRequest | None:
    match cause:
        case ev.TaskEndCauseNoticeNoCause():
            return None
        case ev.TaskEndCauseNoticeBuiltIn(code=c):
            return BuiltInCode(c.value)
        case ev.TaskEndCauseNoticeCancel(cause=c):
            return CancelCause(c.value)
        case ev.TaskEndCauseNoticeStoppedAtStopRequest():
            return StoppedAtStopRequest()
        case ev.TaskEndCauseNoticeDeadline(cause=c):
            return DeadlineCause(c.value)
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


def _convert_failure_notice(notice: ev.FailureNotice) -> BuiltInCode | DeclaredErrorCode:
    match notice:
        case ev.FailureNoticeBuiltIn(code=c):
            return BuiltInCode(c.value)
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


def _end_request_reason(reason: ev.EndRequestReasonNotice) -> str | EndRequestReasonErased:
    match reason:
        case ev.EndRequestReasonNoticeGiven(value=text):
            return text
        case ev.EndRequestReasonNoticeErased():
            return EndRequestReasonErased()


def _unwrap_opt_step(field: ev.OptionalStep) -> int | None:
    if isinstance(field, ev.OptionalStepPresent):
        return field.value
    return None
