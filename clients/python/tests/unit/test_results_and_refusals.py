"""Unit tests for `Ok`, `Err`, every v9 `Refusal` class, ID/token parsers, `RunFilter`, and `events_conv`."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import cast

import pytest

import perennial
from perennial._catalog import wire_ops as wo
from perennial import (
    ApplyRefused,
    AttemptLostClaim,
    BatchItemKeyConflict,
    BatchItemRefused,
    BatchItemRunLimitFull,
    CallName,
    CallerTransactionFailed,
    CancelRefusedTaskRunning,
    ChangeToken,
    CommandNotAllowedInState,
    CommandOnOwnRun,
    HeldCall,
    DeployError,
    EndHookOf,
    Err,
    FeedGap,
    FeedPosition,
    FeedPositionAheadOfReader,
    FeedReaderNotRegistered,
    FireTimeTakenByAnotherRun,
    GraphNotBuiltYet,
    PerennialDefect,
    IdRangeClosed,
    InvalidCall,
    KeyRunEndedInsideWindow,
    KeyRunEndedKeyKeptForever,
    KeyRunEnding,
    NameKind,
    NamedTarget,
    NewSegmentWithOpenSteps,
    NotQuarantined,
    Ok,
    OutcomeUnknowable,
    PageCursor,
    ChildProcessIncidentId,
    QuarantineId,
    QuarantineNotCurrent,
    QuarantineReason,
    Reason,
    ReasonSubject,
    InvalidCallCode,
    TransientCode,
    DeployCode,
    RepeatRefusedFirstCallNotCommitted,
    RerunOf,
    RerunRefusedSourceCompleted,
    RerunRefusedSourceNotEnded,
    RerunSourceIsChild,
    RetryCondition,
    RunAlreadyEnded,
    RunDroppedByRetention,
    RunDroppedOutsideRetention,
    RunFilter,
    RunLimitFull,
    RunNotFound,
    RunNotFoundMayStillCommit,
    RunOfAnotherDefinition,
    ScheduleOwnedByCode,
    ScheduleWasRemoved,
    ScheduledFire,
    SentByCaller,
    SentByRun,
    SchemaVersions,
    SignalBufferFull,
    SignalDedupKeyConflict,
    SignalRefusedWorkflowRunEnding,
    StateChangeCause,
    ItemLimitReached,
    StepNotInGraph,
    StepNotRecordedYet,
    TaskRunId,
    TaskRunIsStepOfWorkflowRun,
    TaskRunStateCode,
    TokenOfAnotherRun,
    TransientError,
    ValueErased,
    VersionMoveChangesRunLimit,
    VersionMoveDropsBufferedSignal,
    WaitTargetRunsInsideWakeUp,
    WorkerAlreadyDeclaredDead,
    WorkerId,
    WorkerNotFound,
    WorkflowRunId,
)
from perennial._catalog import catalog as cat
from perennial.core.events_conv import convert_state_change_cause, decode_origin_dict
# SAFETY: the test pins the private set `_NO_PAYLOAD_CLASSES` of payload-free refusal classes against the catalog
from perennial.core.refusals import _NO_PAYLOAD_CLASSES, KeyConflictWire, ScheduleNameTakenWire, decode_refusal  # pyright: ignore[reportPrivateUsage]

_UID = uuid.UUID('0195b77c-8a7a-7d00-9f1a-000000000123')
_TS_US = 1_780_000_000_000_000


def test_ok_and_err_value_equality_pattern_match_and_repr() -> None:
    """`Ok` and `Err` support attribute access, structural pattern matching, equality, and repr."""
    ok1 = Ok(123)
    ok2 = Ok(123)
    err1 = Err('boom')
    err2 = Err('boom')
    assert ok1.value == 123
    assert err1.error == 'boom'
    assert ok1 == ok2 and ok1 != Ok(124) and ok1 != err1
    assert err1 == err2 and err1 != Err('other')
    assert '123' in repr(ok1) and 'boom' in repr(err1)
    match ok1:
        case Ok(v):
            assert v == 123
    match err1:
        case Err(e):
            assert e == 'boom'


def test_perennial_defect_preserves_subject_and_cause() -> None:
    """`PerennialDefect` is a `BaseException` subclass carrying `subject` and `cause`."""
    defect = PerennialDefect('wire', 'corrupt frame')
    assert isinstance(defect, BaseException)
    assert defect.subject == 'wire'
    assert defect.cause == 'corrupt frame'
    assert 'wire' in str(defect) and 'corrupt frame' in str(defect)


def test_refusal_base_fields_and_retry_conditions() -> None:
    """`InvalidCall`, `TransientError`, and `DeployError` expose exact `code`, `retry`, `subject`, `detail`."""
    subj = ReasonSubject(call=CallName.SEND, target=NamedTarget(kind=NameKind.TASK, name='t'))
    inv = InvalidCall(code=InvalidCallCode.INPUT_REFUSED, field='input', subject=subj, detail='bad')
    assert isinstance(inv, Reason)
    assert inv.retry is RetryCondition.AFTER_CALL_CHANGE
    assert inv.field == 'input'
    assert inv.subject == subj

    tr = TransientError(code=TransientCode.DATABASE_UNREACHABLE, subject=subj, detail='db down')
    assert isinstance(tr, Reason)
    assert tr.retry is RetryCondition.LATER

    dep = DeployError(code=DeployCode.DATABASE_SCHEMA_OBJECT_MISSING, subject=subj, detail='missing')
    assert isinstance(dep, Reason)
    assert dep.retry is RetryCondition.AFTER_DEPLOYMENT_CHANGE


@pytest.mark.parametrize(
    ('cls_name', 'expected_cls'),
    [
        pytest.param('ScheduleNameTaken', ScheduleNameTakenWire, id='ScheduleNameTaken'),
        pytest.param('RunNotFound', RunNotFound, id='RunNotFound'),
        pytest.param('AttemptLostClaim', AttemptLostClaim, id='AttemptLostClaim'),
        pytest.param('RunDroppedByRetention', RunDroppedByRetention, id='RunDroppedByRetention'),
        pytest.param('RunDroppedOutsideRetention', RunDroppedOutsideRetention, id='RunDroppedOutsideRetention'),
        pytest.param('SignalRefusedWorkflowRunEnding', SignalRefusedWorkflowRunEnding, id='SignalRefusedWorkflowRunEnding'),
        pytest.param('ScheduleWasRemoved', ScheduleWasRemoved, id='ScheduleWasRemoved'),
        pytest.param('RepeatRefusedFirstCallNotCommitted', RepeatRefusedFirstCallNotCommitted, id='RepeatRefusedFirstCallNotCommitted'),
        pytest.param('RunNotFoundMayStillCommit', RunNotFoundMayStillCommit, id='RunNotFoundMayStillCommit'),
        pytest.param('CancelRefusedTaskRunning', CancelRefusedTaskRunning, id='CancelRefusedTaskRunning'),
        pytest.param('TokenOfAnotherRun', TokenOfAnotherRun, id='TokenOfAnotherRun'),
        pytest.param('WaitTargetRunsInsideWakeUp', WaitTargetRunsInsideWakeUp, id='WaitTargetRunsInsideWakeUp'),
        pytest.param('CommandOnOwnRun', CommandOnOwnRun, id='CommandOnOwnRun'),
        pytest.param('VersionMoveChangesRunLimit', VersionMoveChangesRunLimit, id='VersionMoveChangesRunLimit'),
        pytest.param('FeedPositionAheadOfReader', FeedPositionAheadOfReader, id='FeedPositionAheadOfReader'),
        pytest.param('ScheduleOwnedByCode', ScheduleOwnedByCode, id='ScheduleOwnedByCode'),
        pytest.param('NotQuarantined', NotQuarantined, id='NotQuarantined'),
        pytest.param('RerunRefusedSourceCompleted', RerunRefusedSourceCompleted, id='RerunRefusedSourceCompleted'),
        pytest.param('StepNotInGraph', StepNotInGraph, id='StepNotInGraph'),
        pytest.param('IdRangeClosed', IdRangeClosed, id='IdRangeClosed'),
        pytest.param('WorkerNotFound', WorkerNotFound, id='WorkerNotFound'),
        pytest.param('ValueErased', ValueErased, id='ValueErased'),
        pytest.param('RerunRefusedSourceNotEnded', RerunRefusedSourceNotEnded, id='RerunRefusedSourceNotEnded'),
        pytest.param('StepNotRecordedYet', StepNotRecordedYet, id='StepNotRecordedYet'),
        pytest.param('GraphNotBuiltYet', GraphNotBuiltYet, id='GraphNotBuiltYet'),
        pytest.param('FeedReaderNotRegistered', FeedReaderNotRegistered, id='FeedReaderNotRegistered'),
    ],
)
def test_decode_refusal_every_no_payload_class(cls_name: str, expected_cls: type[object]) -> None:
    """Every no-payload refusal class in `_NO_PAYLOAD_CLASSES` decodes cleanly from wire JSON."""
    assert cls_name in _NO_PAYLOAD_CLASSES or cls_name == 'ScheduleNameTaken'  # the wire outcome of a schedule name conflict
    rec = {
        'class': cls_name,
        'code': 'RUN_NOT_FOUND',
        'retry': 'NEVER',
        'subject': {'call': 'STATE', 'target': None},
        'detail': f'detail for {cls_name}',
    }
    decoded = decode_refusal(json.dumps(rec).encode('utf-8'))
    assert isinstance(decoded, expected_cls)
    assert decoded.detail == f'detail for {cls_name}'


def test_a_reused_command_id_is_a_defect_because_the_client_makes_each_id() -> None:
    rec = {
        'class': 'CommandIdReused',
        'code': 'COMMAND_ID_REUSED',
        'retry': 'AFTER_CALL_CHANGE',
        'subject': {'call': 'CANCEL_RUN', 'target': None},
        'detail': 'another command',
    }
    with pytest.raises(PerennialDefect, match='was used for another command'):
        decode_refusal(json.dumps(rec).encode('utf-8'))


@pytest.mark.parametrize(
    ('rec', 'expected_cls'),
    [
        pytest.param(
            {'class': 'Transient', 'code': 'DATABASE_UNREACHABLE', 'retry': 'LATER', 'subject': {'call': 'SEND', 'target': None}, 'detail': 'down'},
            TransientError,
            id='Transient',
        ),
        pytest.param(
            {'class': 'Deploy', 'code': 'DATABASE_SCHEMA_OBJECT_MISSING', 'retry': 'AFTER_DEPLOY', 'subject': {'call': 'SEND', 'target': None}, 'detail': 'no schema'},
            DeployError,
            id='Deploy',
        ),
        pytest.param(
            {'class': 'InvalidCall', 'code': 'INPUT_REFUSED', 'retry': 'AFTER_CALL_CHANGE', 'subject': {'call': 'SEND', 'target': None}, 'detail': 'bad', 'field': 'input'},
            InvalidCall,
            id='InvalidCall',
        ),
        pytest.param(
            {'class': 'KeyConflict', 'code': 'KEY_CONFLICT', 'retry': 'NEVER', 'subject': {'call': 'SEND', 'target': None}, 'detail': 'dup', 'existing': {'kind': 'task', 'id': str(_UID)}},
            KeyConflictWire,
            id='KeyConflict_task',
        ),
        pytest.param(
            {'class': 'KeyConflict', 'code': 'KEY_CONFLICT', 'retry': 'NEVER', 'subject': {'call': 'START', 'target': None}, 'detail': 'dup', 'existing': {'kind': 'workflow', 'id': str(_UID)}},
            KeyConflictWire,
            id='KeyConflict_workflow',
        ),
        pytest.param(
            {'class': 'RunOfAnotherDefinition', 'code': 'RUN_OF_ANOTHER_DEFINITION', 'retry': 'NEVER', 'subject': {'call': 'STATE', 'target': None}, 'detail': 'wrong', 'found': {'name_kind': 'TASK', 'name': 'other'}},
            RunOfAnotherDefinition,
            id='RunOfAnotherDefinition',
        ),
        pytest.param(
            {'class': 'TaskRunIsStepOfWorkflowRun', 'code': 'TASK_RUN_IS_STEP_OF_WORKFLOW_RUN', 'retry': 'NEVER', 'subject': {'call': 'CANCEL_RUN', 'target': None}, 'detail': 'step', 'workflow_run': str(_UID)},
            TaskRunIsStepOfWorkflowRun,
            id='TaskRunIsStepOfWorkflowRun',
        ),
        pytest.param(
            {'class': 'SignalDedupKeyConflict', 'code': 'SIGNAL_DEDUP_KEY_CONFLICT', 'retry': 'NEVER', 'subject': {'call': 'SIGNAL', 'target': None}, 'detail': 'dup', 'first_sent_at': _TS_US},
            SignalDedupKeyConflict,
            id='SignalDedupKeyConflict',
        ),
        pytest.param(
            {'class': 'RunAlreadyEnded', 'code': 'RUN_ALREADY_ENDED', 'retry': 'NEVER', 'subject': {'call': 'CANCEL_RUN', 'target': None}, 'detail': 'ended', 'end': 'COMPLETED', 'ended_at': _TS_US},
            RunAlreadyEnded,
            id='RunAlreadyEnded',
        ),
        pytest.param(
            {'class': 'RunLimitFull', 'code': 'RUN_LIMIT_FULL', 'retry': 'LATER', 'subject': {'call': 'SEND', 'target': None}, 'detail': 'full', 'limit': 'cap', 'max_open': 5},
            RunLimitFull,
            id='RunLimitFull',
        ),
        pytest.param(
            {'class': 'CommandNotAllowedInState', 'code': 'COMMAND_NOT_ALLOWED_IN_STATE', 'retry': 'NEVER', 'subject': {'call': 'PAUSE_WORKFLOW_RUN', 'target': None}, 'detail': 'paused', 'state': {'run_kind': 'workflow', 'state': 'PAUSED'}},
            CommandNotAllowedInState,
            id='CommandNotAllowedInState',
        ),
        pytest.param(
            {'class': 'SignalBufferFull', 'code': 'SIGNAL_BUFFER_FULL', 'retry': 'LATER', 'subject': {'call': 'SIGNAL', 'target': None}, 'detail': 'full', 'buffer_limit': 4},
            SignalBufferFull,
            id='SignalBufferFull',
        ),
        pytest.param(
            {'class': 'ItemLimitReached', 'code': 'ITEM_LIMIT_REACHED', 'retry': 'NEVER', 'subject': {'call': 'STATE', 'target': None}, 'detail': 'limit', 'items': 100},
            ItemLimitReached,
            id='ItemLimitReached',
        ),
        pytest.param(
            {'class': 'ApplyRefused', 'code': 'APPLY_REFUSED', 'retry': 'NEVER', 'subject': {'call': 'HELD_ANSWER', 'target': None}, 'detail': 'refused', 'cause': {'class': 'InvalidCall', 'code': 'INPUT_REFUSED', 'field': 'input'}},
            ApplyRefused,
            id='ApplyRefused_invalid_call',
        ),
        pytest.param(
            {'class': 'OutcomeUnknowable', 'code': 'OUTCOME_UNKNOWABLE', 'retry': 'NEVER', 'subject': {'call': 'REPEAT', 'target': None}, 'detail': 'gone', 'run_ids': {'kind': 'runs', 'runs': [{'kind': 'task', 'id': str(_UID)}]}},
            OutcomeUnknowable,
            id='OutcomeUnknowable',
        ),
        pytest.param(
            {'class': 'CallerTransactionFailed', 'code': 'CALLER_TRANSACTION_FAILED', 'retry': 'NEVER', 'subject': {'call': 'SEND', 'target': None}, 'detail': 'tx', 'cause': {'code': 'DATABASE_UNREACHABLE'}},
            CallerTransactionFailed,
            id='CallerTransactionFailed',
        ),
        pytest.param(
            {'class': 'RerunSourceIsChild', 'code': 'RERUN_SOURCE_IS_CHILD', 'retry': 'NEVER', 'subject': {'call': 'RERUN', 'target': None}, 'detail': 'child', 'root': str(_UID)},
            RerunSourceIsChild,
            id='RerunSourceIsChild',
        ),
        pytest.param(
            {'class': 'NewSegmentWithOpenSteps', 'code': 'NEW_SEGMENT_WITH_OPEN_STEPS', 'retry': 'NEVER', 'subject': {'call': 'STATE', 'target': None}, 'detail': 'open', 'open_steps': 2},
            NewSegmentWithOpenSteps,
            id='NewSegmentWithOpenSteps',
        ),
        pytest.param(
            {'class': 'VersionMoveDropsBufferedSignal', 'code': 'VERSION_MOVE_DROPS_BUFFERED_SIGNAL', 'retry': 'NEVER', 'subject': {'call': 'MOVE_WORKFLOW_TO_VERSION', 'target': None}, 'detail': 'sig', 'signal': 'approval'},
            VersionMoveDropsBufferedSignal,
            id='VersionMoveDropsBufferedSignal',
        ),
        pytest.param(
            {'class': 'FireTimeTakenByAnotherRun', 'code': 'FIRE_TIME_TAKEN_BY_ANOTHER_RUN', 'retry': 'NEVER', 'subject': {'call': 'FIRE_SCHEDULE', 'target': None}, 'detail': 'taken', 'run': {'kind': 'workflow', 'id': str(_UID)}},
            FireTimeTakenByAnotherRun,
            id='FireTimeTakenByAnotherRun',
        ),
        pytest.param(
            {'class': 'BatchItemRefused', 'code': 'BATCH_ITEM_REFUSED', 'retry': 'NEVER', 'subject': {'call': 'SEND_BATCH', 'target': None}, 'detail': 'bad item', 'item': 1, 'cause': {'class': 'InvalidCall', 'code': 'INPUT_REFUSED', 'field': 'input'}},
            BatchItemRefused,
            id='BatchItemRefused',
        ),
        pytest.param(
            {'class': 'BatchItemKeyConflict', 'code': 'BATCH_ITEM_KEY_CONFLICT', 'retry': 'NEVER', 'subject': {'call': 'SEND_BATCH', 'target': None}, 'detail': 'key conflict', 'item': 0, 'existing': {'kind': 'task', 'id': str(_UID)}},
            BatchItemKeyConflict,
            id='BatchItemKeyConflict',
        ),
        pytest.param(
            {'class': 'BatchItemRunLimitFull', 'code': 'BATCH_ITEM_RUN_LIMIT_FULL', 'retry': 'LATER', 'subject': {'call': 'SEND_BATCH', 'target': None}, 'detail': 'limit', 'item': 0, 'limit': 'per_customer'},
            BatchItemRunLimitFull,
            id='BatchItemRunLimitFull',
        ),
        pytest.param(
            {'class': 'QuarantineNotCurrent', 'code': 'QUARANTINE_NOT_CURRENT', 'retry': 'NEVER', 'subject': {'call': 'UNBLOCK_WORKFLOW_RUN', 'target': None}, 'detail': 'stale', 'current': {'kind': 'no_quarantine'}},
            QuarantineNotCurrent,
            id='QuarantineNotCurrent_none',
        ),
        pytest.param(
            {'class': 'QuarantineNotCurrent', 'code': 'QUARANTINE_NOT_CURRENT', 'retry': 'NEVER', 'subject': {'call': 'UNBLOCK_WORKFLOW_RUN', 'target': {'kind': 'run', 'run': {'kind': 'workflow', 'id': str(_UID)}}}, 'detail': 'stale', 'current': {'kind': 'quarantine', 'quarantine_id': '7'}},
            QuarantineNotCurrent,
            id='QuarantineNotCurrent_current',
        ),
        pytest.param(
            {'class': 'FeedGap', 'code': 'FEED_GAP', 'retry': 'AFTER_CALL_CHANGE', 'subject': {'call': 'READ_FEED', 'target': None}, 'detail': 'gap', 'lowest_position': {'text': perennial.FeedPosition('EVENT', 1, 5).to_text()}},
            FeedGap,
            id='FeedGap',
        ),
        pytest.param(
            {'class': 'WorkerAlreadyDeclaredDead', 'code': 'WORKER_ALREADY_DECLARED_DEAD', 'retry': 'NEVER', 'subject': {'call': 'DRAIN_WORKER', 'target': None}, 'detail': 'dead', 'dead_at': _TS_US},
            WorkerAlreadyDeclaredDead,
            id='WorkerAlreadyDeclaredDead',
        ),
        pytest.param(
            {'class': 'KeyRunEnding', 'code': 'KEY_RUN_ENDING', 'retry': 'LATER', 'subject': {'call': 'SIGNAL_OR_START', 'target': None}, 'detail': 'ending', 'run': str(_UID)},
            KeyRunEnding,
            id='KeyRunEnding',
        ),
        pytest.param(
            {'class': 'KeyRunEndedInsideWindow', 'code': 'KEY_RUN_ENDED_INSIDE_WINDOW', 'retry': 'LATER', 'subject': {'call': 'SIGNAL_OR_START', 'target': None}, 'detail': 'window', 'ended_run': str(_UID), 'window_ends_at': _TS_US},
            KeyRunEndedInsideWindow,
            id='KeyRunEndedInsideWindow',
        ),
        pytest.param(
            {'class': 'KeyRunEndedKeyKeptForever', 'code': 'KEY_RUN_ENDED_KEY_KEPT_FOREVER', 'retry': 'AFTER_CALL_CHANGE', 'subject': {'call': 'SIGNAL_OR_START', 'target': None}, 'detail': 'forever', 'ended_run': str(_UID)},
            KeyRunEndedKeyKeptForever,
            id='KeyRunEndedKeyKeptForever',
        ),
    ],
)
# SAFETY: the record is a parsed wire refusal: a JSON object with str, int and null values
def test_decode_refusal_every_payload_class(rec: dict[str, object], expected_cls: type[object]) -> None:
    """Every payload-bearing wire refusal class decodes cleanly to its typed v9 `Refusal` subclass."""
    decoded = decode_refusal(json.dumps(rec).encode('utf-8'))
    assert isinstance(decoded, expected_cls), (rec['class'], type(decoded))


def test_quarantine_not_current_current_carries_the_run_id_of_the_subject() -> None:
    rec = {
        'class': 'QuarantineNotCurrent',
        'code': 'QUARANTINE_NOT_CURRENT',
        'retry': 'NEVER',
        'subject': {'call': 'UNBLOCK_WORKFLOW_RUN', 'target': {'kind': 'run', 'run': {'kind': 'workflow', 'id': str(_UID)}}},
        'detail': 'stale',
        'current': {'kind': 'quarantine', 'quarantine_id': '7'},
    }
    decoded = decode_refusal(json.dumps(rec).encode('utf-8'))
    assert isinstance(decoded, QuarantineNotCurrent)
    assert decoded.current == QuarantineId(7, _UID)
    assert decoded.current is not None and decoded.current.to_text() == QuarantineId(7, _UID).to_text()


@pytest.mark.parametrize(
    'bad_meta',
    [
        pytest.param(b'not-json', id='malformed_json'),
        pytest.param(
            json.dumps({'class': 'NonExistentRefusal', 'code': 'RUN_NOT_FOUND', 'retry': 'NEVER', 'subject': {'call': 'STATE', 'target': None}, 'detail': 'x'}).encode('utf-8'),
            id='unknown_refusal_class',
        ),
    ],
)
def test_decode_refusal_corrupt_wire_raises_perennial_defect(bad_meta: bytes) -> None:
    """Malformed refusal JSON or unknown refusal class raises `PerennialDefect`."""
    with pytest.raises(PerennialDefect):
        decode_refusal(bad_meta)


@pytest.mark.parametrize(
    ('cls', 'obj'),
    [
        pytest.param(TaskRunId, TaskRunId(_UID), id='task_run_id'),
        pytest.param(WorkflowRunId, WorkflowRunId(_UID), id='workflow_run_id'),
        pytest.param(QuarantineId, QuarantineId(7, _UID), id='quarantine_id'),
        pytest.param(WorkerId, WorkerId(42), id='worker_id'),
        pytest.param(ChildProcessIncidentId, ChildProcessIncidentId(42), id='child_process_incident_id'),
        # SAFETY: `parse` answers `Ok` for the text that the core just formatted, so `.value` exists; the extension stub types `_core` loosely
        pytest.param(FeedPosition, FeedPosition.parse(perennial._core.format_feed_position('EVENT', 1, 9)).value, id='feed_position'),  # type: ignore[union-attr]
    ],
)
def test_typed_ids_and_tokens_round_trip(
    cls: type[TaskRunId] | type[WorkflowRunId] | type[QuarantineId] | type[WorkerId] | type[ChildProcessIncidentId] | type[FeedPosition],
    obj: TaskRunId | WorkflowRunId | QuarantineId | WorkerId | ChildProcessIncidentId | FeedPosition,
) -> None:
    """Typed v9 IDs and positions round-trip cleanly through `to_text()` and `parse()`."""
    text = obj.to_text()
    parsed = cls.parse(text)
    assert isinstance(parsed, Ok) and parsed.value == obj


@pytest.mark.parametrize(
    ('cls', 'bad_text'),
    [
        pytest.param(TaskRunId, '', id='task_run_id_empty'),
        pytest.param(TaskRunId, 'not-a-valid-id', id='task_run_id_malformed'),
        pytest.param(WorkflowRunId, 'tr_wrong_prefix', id='workflow_run_id_wrong_prefix'),
        pytest.param(QuarantineId, 'bad-quarantine', id='quarantine_id_malformed'),
        pytest.param(WorkerId, 'wk_invalid', id='worker_id_malformed'),
        pytest.param(ChildProcessIncidentId, 'ci_invalid', id='child_process_incident_id_malformed'),
        pytest.param(FeedPosition, 'fp_invalid', id='feed_position_malformed'),
        pytest.param(ChangeToken, 'ct_invalid', id='change_token_malformed'),
        pytest.param(PageCursor, 'pc_invalid', id='page_cursor_malformed'),
        pytest.param(HeldCall, 'dc_invalid', id='held_call_malformed'),
    ],
)
def test_typed_ids_and_tokens_reject_malformed_text(
    cls: type[TaskRunId] | type[WorkflowRunId] | type[QuarantineId] | type[WorkerId] | type[ChildProcessIncidentId] | type[FeedPosition] | type[ChangeToken] | type[PageCursor] | type[HeldCall],
    bad_text: str,
) -> None:
    """Every typed ID / token / cursor returns `InvalidCall` on malformed text."""
    res = cls.parse(bad_text)
    assert isinstance(res, Err)
    assert isinstance(res.error, InvalidCall)


def _wire_filter_of(run_filter: RunFilter) -> object:
    return run_filter._wire_filter  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it


def test_a_run_list_with_no_set_asks_for_every_member() -> None:
    """A set that is left out is every state, end or reason on the wire, so the core reads one meaning."""
    open_tasks = _wire_filter_of(RunFilter.open_task_runs())
    open_workflows = _wire_filter_of(RunFilter.open_workflow_runs())
    ended_tasks = _wire_filter_of(RunFilter.ended_task_runs())
    ended_workflows = _wire_filter_of(RunFilter.ended_workflow_runs(children=perennial.ChildRuns.INCLUDED))
    quarantined = _wire_filter_of(RunFilter.quarantined_workflow_runs())
    assert isinstance(open_tasks, wo.ListRunsReqFilterOpenTaskRuns)
    assert set(open_tasks.states) == {code.value for code in TaskRunStateCode} - {'ENDED'}
    assert isinstance(open_workflows, wo.ListRunsReqFilterOpenWorkflowRuns)
    assert set(open_workflows.states) == {'ACTIVE', 'PAUSED', 'ENDING'}
    assert isinstance(ended_tasks, wo.ListRunsReqFilterEndedTaskRuns)
    assert set(ended_tasks.ends) == {end.value for end in perennial.RunEndKind}
    assert isinstance(ended_workflows, wo.ListRunsReqFilterEndedWorkflowRuns)
    assert (set(ended_workflows.ends), ended_workflows.children) == ({end.value for end in perennial.RunEndKind}, 'INCLUDED')
    assert isinstance(quarantined, wo.ListRunsReqFilterQuarantinedWorkflowRuns)
    assert set(quarantined.reasons) == {reason.value for reason in QuarantineReason}


def test_a_run_list_keeps_its_narrowings() -> None:
    now = datetime(2026, 6, 1, tzinfo=timezone.utc)
    wire = _wire_filter_of(RunFilter.ended_task_runs(task='pay', ends=perennial.NOT_COMPLETED_ENDS, before=now))
    assert isinstance(wire, wo.ListRunsReqFilterEndedTaskRuns)
    assert wire.target == wo.ListRunsReqFilterOpenTaskRunsTargetTask(name='pay')
    assert (set(wire.ends), wire.before) == ({'FAILED', 'CANCELLED', 'DEADLINE_PASSED'}, now)


@pytest.mark.parametrize(
    ('raw', 'expected_cls'),
    [
        pytest.param({'kind': 'SENT_BY_CALLER'}, SentByCaller, id='origin_caller'),
        pytest.param({'kind': 'SCHEDULED_FIRE', 'schedule': 'nightly', 'fire_time_us': _TS_US}, ScheduledFire, id='origin_schedule'),
        pytest.param({'kind': 'SENT_BY_RUN', 'run_id': str(_UID), 'run_kind': 'WORKFLOW', 'step': 2}, SentByRun, id='origin_run'),
        pytest.param({'kind': 'RERUN_OF', 'source_id': str(_UID), 'source_kind': 'TASK'}, RerunOf, id='origin_rerun'),
        pytest.param({'kind': 'END_HOOK_OF', 'run_id': str(_UID), 'step': None}, EndHookOf, id='origin_end_hook'),
    ],
)
# SAFETY: the value is a parsed wire origin: a JSON object with str, int and null values
def test_events_conv_decode_origin_variants(raw: dict[str, object], expected_cls: type[object]) -> None:
    """All five wire `Origin` dict variants decode into their typed v9 dataclasses."""
    decoded = decode_origin_dict(raw)
    assert isinstance(decoded, expected_cls)


@pytest.mark.parametrize('member', list(cat.StateChangeCause), ids=[m.name for m in cat.StateChangeCause])
def test_events_conv_convert_every_state_change_cause(member: cat.StateChangeCause) -> None:
    """Every core `StateChangeCause` maps cleanly to its v9 `StateChangeCause` member."""
    converted = convert_state_change_cause(member)
    assert isinstance(converted, StateChangeCause)
    assert converted.value == member.value


def test_events_conv_decode_feed_event_json_string() -> None:
    """`decode_feed_event_raw` parses JSON strings delivered by Rust `on_notice` callbacks."""
    import json
    from perennial.core.events_conv import decode_feed_event_raw
    from perennial._runs import TaskRunSentEvent

    payload = json.dumps(['FeedNotice', ['TaskRun', ['Sent', str(_UID), 'pay', ['SentByCaller']]]])
    decoded = decode_feed_event_raw(payload)
    assert isinstance(decoded, TaskRunSentEvent)
    assert decoded.task_name == 'pay'
    with pytest.raises(PerennialDefect):
        decode_feed_event_raw('{not-valid-json')


@pytest.mark.parametrize(
    ('oldest_served_wire', 'expected_oldest_served'),
    [pytest.param(7, 7, id='oldest_served_given'), pytest.param(None, None, id='database_older_than_build')],
)
def test_decode_refusal_schema_versions_target(oldest_served_wire: int | None, expected_oldest_served: int | None) -> None:
    """A schema refusal carries `SchemaVersions` as its subject target, with `oldest_served` absent when the database is older."""
    rec = {
        'class': 'Deploy',
        'code': 'SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS',
        'retry': 'AFTER_DEPLOY',
        'subject': {
            'call': 'SEND',
            'target': {'kind': 'schema_versions', 'found': 9, 'build': 8, 'oldest_served': oldest_served_wire},
        },
        'detail': 'blocked',
    }
    decoded = decode_refusal(json.dumps(rec).encode('utf-8'))
    assert isinstance(decoded, DeployError)
    # SAFETY: the decoded refusal is a `DeployError` whose code the test narrows to the deploy code set
    deploy = cast('DeployError[DeployCode]', decoded)
    assert deploy.code is DeployCode.SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS
    assert deploy.subject.target == SchemaVersions(found=9, build=8, oldest_served=expected_oldest_served)


def test_required_dedup_digest_gives_the_digest_and_refuses_a_missing_one_as_a_defect() -> None:
    """A signal that awaits a reply carries its dedup digest; a missing digest is a `PerennialDefect`, not a made-up id."""
    from perennial._runs import SignalAwaitingReply, SignalDelivery
    from perennial.core.wire_reads import required_dedup_digest

    digest = uuid.uuid4()
    with_digest = SignalAwaitingReply[int](WorkflowRunId(_UID), SignalDelivery.DELIVERED, None, 7, int, 1, digest)
    without_digest = SignalAwaitingReply[int](WorkflowRunId(_UID), SignalDelivery.DELIVERED, None, 7, int, 1, None)
    assert required_dedup_digest(with_digest, 'test') == digest
    with pytest.raises(PerennialDefect, match='no dedup digest'):
        required_dedup_digest(without_digest, 'test')


def test_the_maybe_outcomes_of_commands_and_schedules_carry_the_lost_reply_that_reads_the_state() -> None:
    assert perennial.LostReplyReadsTheState is not None
    assert perennial.MaybeApplied.__annotations__['reason'] == 'LostReplyReadsTheState'
    assert perennial.MaybeScheduleCreated.__annotations__['reason'] == 'LostReplyReadsTheState'
    assert perennial.MaybeFired.__annotations__['reason'] == 'LostReplyReadsTheState'
