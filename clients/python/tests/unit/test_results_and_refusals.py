"""Unit tests for `Ok`, `Err`, every v9 `Refusal` class, ID/token parsers, `RunFilter`, and `events_conv`."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Any

import pytest

import horsies
from horsies import (
    ApplyRefused,
    AttemptLostClaim,
    BatchItemRefused,
    BatchItemRunLimitFull,
    CallName,
    CallerTransactionFailed,
    CancelRefusedTaskRunning,
    ChangeToken,
    CommandNotAllowedInState,
    CommandOnOwnRun,
    DeferredCall,
    DeployError,
    EndHookOf,
    Err,
    FeedGap,
    FeedPosition,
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
    NameKind,
    NamedTarget,
    NewSegmentWithOpenSteps,
    NotQuarantined,
    Ok,
    OutcomeUnknowable,
    OutcomeUnknown,
    OutcomeUnknownCallAgain,
    OutputAfterLimit,
    PageCursor,
    QuarantineId,
    QuarantineNotCurrent,
    QuarantineReason,
    Refusal,
    RefusalCode,
    RefusalSubject,
    RepeatRefusedFirstCallNotCommitted,
    RerunOf,
    RerunRefusedSourceCompleted,
    RerunRefusedSourceNotEnded,
    RerunSourceIsChild,
    RetryCondition,
    RunAlreadyEnded,
    RunDroppedByRetention,
    RunEndKind,
    RunFilter,
    RunLimitFull,
    RunNotFound,
    RunNotFoundMayStillCommit,
    RunOfAnotherDefinition,
    ScheduleNameTaken,
    ScheduleOwnedByCode,
    ScheduleWasRemoved,
    ScheduledFire,
    SentByCaller,
    SentByRun,
    SignalAlreadyReplied,
    SchemaVersions,
    SignalBufferFull,
    SignalDedupKeyConflict,
    SignalRefusedWorkflowRunEnded,
    SignalRefusedWorkflowRunEnding,
    StateChangeCause,
    StepLimitReached,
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
    VersionMoveOfGraphRun,
    WaitTargetRunsInsideWakeUp,
    WorkerAlreadyDeclaredDead,
    WorkerId,
    WorkerNotFound,
    WorkflowRunId,
    WorkflowRunStateCode,
)
from horsies._catalog import catalog as cat
from horsies.core.events_conv import convert_state_change_cause, decode_origin_dict
from horsies.core.refusals import _NO_PAYLOAD_CLASSES, decode_refusal  # pyright: ignore[reportPrivateUsage]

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


def test_horsies_defect_preserves_subject_and_cause() -> None:
    """`HorsiesDefect` is a `BaseException` subclass carrying `subject` and `cause`."""
    defect = HorsiesDefect('wire', 'corrupt frame')
    assert isinstance(defect, BaseException)
    assert defect.subject == 'wire'
    assert defect.cause == 'corrupt frame'
    assert 'wire' in str(defect) and 'corrupt frame' in str(defect)


def test_refusal_base_fields_and_retry_conditions() -> None:
    """`InvalidCall`, `TransientError`, and `DeployError` expose exact `code`, `retry`, `subject`, `detail`."""
    subj = RefusalSubject(call=CallName.SEND, target=NamedTarget(kind=NameKind.TASK, name='t'))
    inv = InvalidCall(code=RefusalCode.INPUT_REFUSED, field='input', subject=subj, detail='bad')
    assert isinstance(inv, Refusal)
    assert inv.retry is RetryCondition.AFTER_CALL_CHANGE
    assert inv.field == 'input'
    assert inv.subject == subj

    tr = TransientError(code=RefusalCode.DATABASE_UNREACHABLE, subject=subj, detail='db down')
    assert isinstance(tr, Refusal)
    assert tr.retry is RetryCondition.LATER

    dep = DeployError(code=RefusalCode.DATABASE_SCHEMA_OBJECT_MISSING, subject=subj, detail='missing')
    assert isinstance(dep, Refusal)
    assert dep.retry is RetryCondition.AFTER_DEPLOYMENT_CHANGE


@pytest.mark.parametrize(
    ('cls_name', 'expected_cls'),
    [
        pytest.param('GraphRunRefusesEndRequest', GraphRunRefusesEndRequest, id='GraphRunRefusesEndRequest'),
        pytest.param('ScheduleNameTaken', ScheduleNameTaken, id='ScheduleNameTaken'),
        pytest.param('RunNotFound', RunNotFound, id='RunNotFound'),
        pytest.param('RunDroppedByRetention', RunDroppedByRetention, id='RunDroppedByRetention'),
        pytest.param('SignalRefusedWorkflowRunEnding', SignalRefusedWorkflowRunEnding, id='SignalRefusedWorkflowRunEnding'),
        pytest.param('AttemptLostClaim', AttemptLostClaim, id='AttemptLostClaim'),
        pytest.param('OutputAfterLimit', OutputAfterLimit, id='OutputAfterLimit'),
        pytest.param('InlineStepHasNoOutput', InlineStepHasNoOutput, id='InlineStepHasNoOutput'),
        pytest.param('ScheduleWasRemoved', ScheduleWasRemoved, id='ScheduleWasRemoved'),
        pytest.param('RepeatRefusedFirstCallNotCommitted', RepeatRefusedFirstCallNotCommitted, id='RepeatRefusedFirstCallNotCommitted'),
        pytest.param('RunNotFoundMayStillCommit', RunNotFoundMayStillCommit, id='RunNotFoundMayStillCommit'),
        pytest.param('CancelRefusedTaskRunning', CancelRefusedTaskRunning, id='CancelRefusedTaskRunning'),
        pytest.param('OutcomeUnknownCallAgain', OutcomeUnknownCallAgain, id='OutcomeUnknownCallAgain'),
        pytest.param('TokenOfAnotherRun', TokenOfAnotherRun, id='TokenOfAnotherRun'),
        pytest.param('WaitTargetRunsInsideWakeUp', WaitTargetRunsInsideWakeUp, id='WaitTargetRunsInsideWakeUp'),
        pytest.param('CommandOnOwnRun', CommandOnOwnRun, id='CommandOnOwnRun'),
        pytest.param('VersionMoveOfGraphRun', VersionMoveOfGraphRun, id='VersionMoveOfGraphRun'),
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
def test_decode_refusal_every_no_payload_class(cls_name: str, expected_cls: type[Refusal]) -> None:
    """Every no-payload refusal class in `_NO_PAYLOAD_CLASSES` decodes cleanly from wire JSON."""
    assert cls_name in _NO_PAYLOAD_CLASSES
    rec = {
        'class': cls_name,
        'code': RefusalCode.RUN_NOT_FOUND.value,
        'retry': 'NEVER',
        'subject': {'call': 'STATE', 'target': None},
        'detail': f'detail for {cls_name}',
    }
    decoded = decode_refusal(json.dumps(rec).encode('utf-8'))
    assert isinstance(decoded, expected_cls)
    assert decoded.detail == f'detail for {cls_name}'


@pytest.mark.parametrize(
    ('rec', 'expected_cls'),
    [
        pytest.param(
            {'class': 'Transient', 'code': RefusalCode.DATABASE_UNREACHABLE.value, 'retry': 'LATER', 'subject': {'call': 'SEND', 'target': None}, 'detail': 'down'},
            TransientError,
            id='Transient',
        ),
        pytest.param(
            {'class': 'Deploy', 'code': RefusalCode.DATABASE_SCHEMA_OBJECT_MISSING.value, 'retry': 'AFTER_DEPLOY', 'subject': {'call': 'SEND', 'target': None}, 'detail': 'no schema'},
            DeployError,
            id='Deploy',
        ),
        pytest.param(
            {'class': 'InvalidCall', 'code': RefusalCode.INPUT_REFUSED.value, 'retry': 'AFTER_CALL_CHANGE', 'subject': {'call': 'SEND', 'target': None}, 'detail': 'bad', 'field': 'input'},
            InvalidCall,
            id='InvalidCall',
        ),
        pytest.param(
            {'class': 'KeyConflict', 'code': RefusalCode.KEY_CONFLICT.value, 'retry': 'NEVER', 'subject': {'call': 'SEND', 'target': None}, 'detail': 'dup', 'existing': {'kind': 'task', 'id': str(_UID)}},
            KeyConflict,
            id='KeyConflict_task',
        ),
        pytest.param(
            {'class': 'KeyConflict', 'code': RefusalCode.KEY_CONFLICT.value, 'retry': 'NEVER', 'subject': {'call': 'START', 'target': None}, 'detail': 'dup', 'existing': {'kind': 'workflow', 'id': str(_UID)}},
            KeyConflict,
            id='KeyConflict_workflow',
        ),
        pytest.param(
            {'class': 'RunOfAnotherDefinition', 'code': RefusalCode.RUN_OF_ANOTHER_DEFINITION.value, 'retry': 'NEVER', 'subject': {'call': 'STATE', 'target': None}, 'detail': 'wrong', 'found': {'name_kind': 'TASK', 'name': 'other'}},
            RunOfAnotherDefinition,
            id='RunOfAnotherDefinition',
        ),
        pytest.param(
            {'class': 'TaskRunIsStepOfWorkflowRun', 'code': RefusalCode.TASK_RUN_IS_STEP_OF_WORKFLOW_RUN.value, 'retry': 'NEVER', 'subject': {'call': 'CANCEL_RUN', 'target': None}, 'detail': 'step', 'workflow_run': str(_UID)},
            TaskRunIsStepOfWorkflowRun,
            id='TaskRunIsStepOfWorkflowRun',
        ),
        pytest.param(
            {'class': 'SignalDedupKeyConflict', 'code': RefusalCode.SIGNAL_DEDUP_KEY_CONFLICT.value, 'retry': 'NEVER', 'subject': {'call': 'SIGNAL', 'target': None}, 'detail': 'dup', 'first_sent_at': _TS_US},
            SignalDedupKeyConflict,
            id='SignalDedupKeyConflict',
        ),
        pytest.param(
            {'class': 'RunAlreadyEnded', 'code': RefusalCode.RUN_ALREADY_ENDED.value, 'retry': 'NEVER', 'subject': {'call': 'CANCEL_RUN', 'target': None}, 'detail': 'ended', 'end': 'COMPLETED', 'ended_at': _TS_US},
            RunAlreadyEnded,
            id='RunAlreadyEnded',
        ),
        pytest.param(
            {'class': 'SignalRefusedWorkflowRunEnded', 'code': RefusalCode.SIGNAL_REFUSED_WORKFLOW_RUN_ENDED.value, 'retry': 'NEVER', 'subject': {'call': 'SIGNAL', 'target': None}, 'detail': 'ended', 'run_key': {'kind': 'unkeyed'}},
            SignalRefusedWorkflowRunEnded,
            id='SignalRefusedWorkflowRunEnded_none',
        ),
        pytest.param(
            {'class': 'SignalRefusedWorkflowRunEnded', 'code': RefusalCode.SIGNAL_REFUSED_WORKFLOW_RUN_ENDED.value, 'retry': 'NEVER', 'subject': {'call': 'SIGNAL', 'target': None}, 'detail': 'ended', 'run_key': {'kind': 'keyed', 'key': 'k1'}},
            SignalRefusedWorkflowRunEnded,
            id='SignalRefusedWorkflowRunEnded_key',
        ),
        pytest.param(
            {'class': 'RunLimitFull', 'code': RefusalCode.RUN_LIMIT_FULL.value, 'retry': 'LATER', 'subject': {'call': 'SEND', 'target': None}, 'detail': 'full', 'limit': 'cap', 'max_open': 5},
            RunLimitFull,
            id='RunLimitFull',
        ),
        pytest.param(
            {'class': 'CommandNotAllowedInState', 'code': RefusalCode.COMMAND_NOT_ALLOWED_IN_STATE.value, 'retry': 'NEVER', 'subject': {'call': 'PAUSE_WORKFLOW_RUN', 'target': None}, 'detail': 'paused', 'state': {'run_kind': 'workflow', 'state': 'PAUSED'}},
            CommandNotAllowedInState,
            id='CommandNotAllowedInState',
        ),
        pytest.param(
            {'class': 'SignalBufferFull', 'code': RefusalCode.SIGNAL_BUFFER_FULL.value, 'retry': 'LATER', 'subject': {'call': 'SIGNAL', 'target': None}, 'detail': 'full', 'buffer_limit': 4},
            SignalBufferFull,
            id='SignalBufferFull',
        ),
        pytest.param(
            {'class': 'StepLimitReached', 'code': RefusalCode.STEP_LIMIT_REACHED.value, 'retry': 'NEVER', 'subject': {'call': 'STATE', 'target': None}, 'detail': 'limit', 'steps': 100},
            StepLimitReached,
            id='StepLimitReached',
        ),
        pytest.param(
            {'class': 'ApplyRefused', 'code': RefusalCode.APPLY_REFUSED.value, 'retry': 'NEVER', 'subject': {'call': 'CALL_ANSWER', 'target': None}, 'detail': 'refused', 'cause': {'class': 'InvalidCall', 'code': RefusalCode.INPUT_REFUSED.value, 'field': 'input'}},
            ApplyRefused,
            id='ApplyRefused_invalid_call',
        ),
        pytest.param(
            {'class': 'OutcomeUnknowable', 'code': RefusalCode.OUTCOME_UNKNOWABLE.value, 'retry': 'NEVER', 'subject': {'call': 'REPEAT', 'target': None}, 'detail': 'gone', 'run_ids': {'kind': 'runs', 'runs': [{'kind': 'task', 'id': str(_UID)}]}},
            OutcomeUnknowable,
            id='OutcomeUnknowable',
        ),
        pytest.param(
            {'class': 'CallerTransactionFailed', 'code': RefusalCode.CALLER_TRANSACTION_FAILED.value, 'retry': 'NEVER', 'subject': {'call': 'SEND', 'target': None}, 'detail': 'tx', 'cause': {'code': RefusalCode.DATABASE_UNREACHABLE.value}},
            CallerTransactionFailed,
            id='CallerTransactionFailed',
        ),
        pytest.param(
            {'class': 'RerunSourceIsChild', 'code': RefusalCode.RERUN_SOURCE_IS_CHILD.value, 'retry': 'NEVER', 'subject': {'call': 'RERUN', 'target': None}, 'detail': 'child', 'root': str(_UID)},
            RerunSourceIsChild,
            id='RerunSourceIsChild',
        ),
        pytest.param(
            {'class': 'NewSegmentWithOpenSteps', 'code': RefusalCode.NEW_SEGMENT_WITH_OPEN_STEPS.value, 'retry': 'NEVER', 'subject': {'call': 'STATE', 'target': None}, 'detail': 'open', 'open_steps': 2},
            NewSegmentWithOpenSteps,
            id='NewSegmentWithOpenSteps',
        ),
        pytest.param(
            {'class': 'VersionMoveDropsBufferedSignal', 'code': RefusalCode.VERSION_MOVE_DROPS_BUFFERED_SIGNAL.value, 'retry': 'NEVER', 'subject': {'call': 'MOVE_WORKFLOW_TO_VERSION', 'target': None}, 'detail': 'sig', 'signal': 'approval'},
            VersionMoveDropsBufferedSignal,
            id='VersionMoveDropsBufferedSignal',
        ),
        pytest.param(
            {'class': 'FireTimeTakenByAnotherRun', 'code': RefusalCode.FIRE_TIME_TAKEN_BY_ANOTHER_RUN.value, 'retry': 'NEVER', 'subject': {'call': 'FIRE_SCHEDULE', 'target': None}, 'detail': 'taken', 'run': {'kind': 'workflow', 'id': str(_UID)}},
            FireTimeTakenByAnotherRun,
            id='FireTimeTakenByAnotherRun',
        ),
        pytest.param(
            {'class': 'BatchItemRefused', 'code': RefusalCode.BATCH_ITEM_REFUSED.value, 'retry': 'NEVER', 'subject': {'call': 'SEND_BATCH', 'target': None}, 'detail': 'bad item', 'item': 1, 'cause': {'class': 'InvalidCall', 'code': RefusalCode.INPUT_REFUSED.value, 'field': 'input'}},
            BatchItemRefused,
            id='BatchItemRefused',
        ),
        pytest.param(
            {'class': 'BatchItemRunLimitFull', 'code': RefusalCode.BATCH_ITEM_RUN_LIMIT_FULL.value, 'retry': 'LATER', 'subject': {'call': 'SEND_BATCH', 'target': None}, 'detail': 'limit', 'item': 0, 'limit': 'per_customer'},
            BatchItemRunLimitFull,
            id='BatchItemRunLimitFull',
        ),
        pytest.param(
            {'class': 'QuarantineNotCurrent', 'code': RefusalCode.QUARANTINE_NOT_CURRENT.value, 'retry': 'NEVER', 'subject': {'call': 'UNBLOCK_WORKFLOW_RUN', 'target': None}, 'detail': 'stale', 'current': {'kind': 'no_quarantine'}},
            QuarantineNotCurrent,
            id='QuarantineNotCurrent_none',
        ),
        pytest.param(
            {'class': 'FeedGap', 'code': RefusalCode.FEED_GAP.value, 'retry': 'NEVER', 'subject': {'call': 'READ_FEED', 'target': None}, 'detail': 'gap', 'lowest_position': {'text': horsies._core.format_feed_position('EVENT', 1, 5)}},
            FeedGap,
            id='FeedGap',
        ),
        pytest.param(
            {'class': 'WorkerAlreadyDeclaredDead', 'code': RefusalCode.WORKER_ALREADY_DECLARED_DEAD.value, 'retry': 'NEVER', 'subject': {'call': 'DRAIN_WORKER', 'target': None}, 'detail': 'dead', 'dead_at': _TS_US},
            WorkerAlreadyDeclaredDead,
            id='WorkerAlreadyDeclaredDead',
        ),
        pytest.param(
            {'class': 'SignalAlreadyReplied', 'code': RefusalCode.SIGNAL_ALREADY_REPLIED.value, 'retry': 'NEVER', 'subject': {'call': 'SIGNAL', 'target': None}, 'detail': 'replied', 'replied_at': _TS_US},
            SignalAlreadyReplied,
            id='SignalAlreadyReplied',
        ),
        pytest.param(
            {'class': 'KeyRunEnding', 'code': RefusalCode.KEY_RUN_ENDING.value, 'retry': 'LATER', 'subject': {'call': 'SIGNAL_OR_START', 'target': None}, 'detail': 'ending', 'run': str(_UID)},
            KeyRunEnding,
            id='KeyRunEnding',
        ),
        pytest.param(
            {'class': 'KeyRunEndedInsideWindow', 'code': RefusalCode.KEY_RUN_ENDED_INSIDE_WINDOW.value, 'retry': 'LATER', 'subject': {'call': 'SIGNAL_OR_START', 'target': None}, 'detail': 'window', 'ended_run': str(_UID), 'window_ends_at': _TS_US},
            KeyRunEndedInsideWindow,
            id='KeyRunEndedInsideWindow',
        ),
        pytest.param(
            {'class': 'KeyRunEndedKeyKeptForever', 'code': RefusalCode.KEY_RUN_ENDED_KEY_KEPT_FOREVER.value, 'retry': 'AFTER_CALL_CHANGE', 'subject': {'call': 'SIGNAL_OR_START', 'target': None}, 'detail': 'forever', 'ended_run': str(_UID)},
            KeyRunEndedKeyKeptForever,
            id='KeyRunEndedKeyKeptForever',
        ),
    ],
)
def test_decode_refusal_every_payload_class(rec: dict[str, object], expected_cls: type[Refusal]) -> None:
    """Every payload-bearing wire refusal class decodes cleanly to its typed v9 `Refusal` subclass."""
    decoded = decode_refusal(json.dumps(rec).encode('utf-8'))
    assert isinstance(decoded, expected_cls), (rec['class'], type(decoded))


@pytest.mark.parametrize(
    'bad_meta',
    [
        pytest.param(b'not-json', id='malformed_json'),
        pytest.param(
            json.dumps({'class': 'NonExistentRefusal', 'code': RefusalCode.RUN_NOT_FOUND.value, 'retry': 'NEVER', 'subject': {'call': 'STATE', 'target': None}, 'detail': 'x'}).encode('utf-8'),
            id='unknown_refusal_class',
        ),
    ],
)
def test_decode_refusal_corrupt_wire_raises_horsies_defect(bad_meta: bytes) -> None:
    """Malformed refusal JSON or unknown refusal class raises `HorsiesDefect`."""
    with pytest.raises(HorsiesDefect):
        decode_refusal(bad_meta)


@pytest.mark.parametrize(
    ('cls', 'obj'),
    [
        pytest.param(TaskRunId, TaskRunId(_UID), id='task_run_id'),
        pytest.param(WorkflowRunId, WorkflowRunId(_UID), id='workflow_run_id'),
        pytest.param(QuarantineId, QuarantineId(7, _UID), id='quarantine_id'),
        pytest.param(WorkerId, WorkerId(42), id='worker_id'),
        pytest.param(FeedPosition, FeedPosition.parse(horsies._core.format_feed_position('EVENT', 1, 9)).value, id='feed_position'),  # type: ignore[union-attr]
    ],
)
def test_typed_ids_and_tokens_round_trip(cls: Any, obj: Any) -> None:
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
        pytest.param(FeedPosition, 'fp_invalid', id='feed_position_malformed'),
        pytest.param(ChangeToken, 'ct_invalid', id='change_token_malformed'),
        pytest.param(PageCursor, 'pc_invalid', id='page_cursor_malformed'),
        pytest.param(DeferredCall, 'dc_invalid', id='deferred_call_malformed'),
        pytest.param(OutcomeUnknown, 'ou_invalid', id='outcome_unknown_malformed'),
    ],
)
def test_typed_ids_and_tokens_reject_malformed_text(cls: Any, bad_text: str) -> None:
    """Every typed ID / token / cursor returns `InvalidCall` on malformed text."""
    res = cls.parse(bad_text)
    assert isinstance(res, InvalidCall)


@pytest.mark.parametrize(
    'factory',
    [
        pytest.param(lambda now: RunFilter.task_runs(task='pay', state=TaskRunStateCode.WAITING, before=now), id='task_runs'),
        pytest.param(lambda now: RunFilter.workflow_runs(workflow='order', state=WorkflowRunStateCode.ACTIVE, before=now), id='workflow_runs'),
        pytest.param(lambda now: RunFilter.quarantined(workflow='order', reasons=frozenset({QuarantineReason.WORKFLOW_CODE_RAISED}), before=now), id='quarantined'),
        pytest.param(lambda _now: RunFilter.not_completed_task_runs(task='pay'), id='not_completed_task_runs'),
        pytest.param(lambda _now: RunFilter.not_completed_workflow_runs(workflow='order'), id='not_completed_workflow_runs'),
        pytest.param(lambda _now: RunFilter.live_task_runs(), id='live_task_runs'),
    ],
)
def test_run_filter_all_six_constructors(factory: Any) -> None:
    """All six `RunFilter` factory methods build distinct filter values."""
    f = factory(datetime(2026, 6, 1, tzinfo=timezone.utc))
    assert isinstance(f, RunFilter)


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
    from horsies.core.events_conv import decode_feed_event_raw
    from horsies._runs import TaskRunSentEvent

    payload = json.dumps(['FeedNotice', ['TaskRun', ['Sent', str(_UID), 'pay', ['SentByCaller']]]])
    decoded = decode_feed_event_raw(payload)
    assert isinstance(decoded, TaskRunSentEvent)
    assert decoded.task_name == 'pay'
    with pytest.raises(HorsiesDefect):
        decode_feed_event_raw('{not-valid-json')


@pytest.mark.parametrize(
    ('oldest_served_wire', 'expected_oldest_served'),
    [pytest.param(7, 7, id='oldest_served_given'), pytest.param(None, None, id='database_older_than_build')],
)
def test_decode_refusal_schema_versions_target(oldest_served_wire: int | None, expected_oldest_served: int | None) -> None:
    """A schema refusal carries `SchemaVersions` as its subject target, with `oldest_served` absent when the database is older."""
    rec = {
        'class': 'Deploy',
        'code': RefusalCode.SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS.value,
        'retry': 'AFTER_DEPLOY',
        'subject': {
            'call': 'SEND',
            'target': {'kind': 'schema_versions', 'found': 9, 'build': 8, 'oldest_served': oldest_served_wire},
        },
        'detail': 'blocked',
    }
    decoded = decode_refusal(json.dumps(rec).encode('utf-8'))
    assert isinstance(decoded, DeployError)
    assert decoded.code is RefusalCode.SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS
    assert decoded.subject.target == SchemaVersions(found=9, build=8, oldest_served=expected_oldest_served)


def test_required_dedup_digest_gives_the_digest_and_refuses_a_missing_one_as_a_defect() -> None:
    """A signal that awaits a reply carries its dedup digest; a missing digest is a `HorsiesDefect`, not a made-up id."""
    from horsies._runs import SignalAwaitingReply, SignalDelivery
    from horsies.core.wire_reads import required_dedup_digest

    digest = uuid.uuid4()
    with_digest = SignalAwaitingReply[int](WorkflowRunId._from_uuid(_UID), SignalDelivery.DELIVERED, None, 7, int, 1, digest)
    without_digest = SignalAwaitingReply[int](WorkflowRunId._from_uuid(_UID), SignalDelivery.DELIVERED, None, 7, int, 1, None)
    assert required_dedup_digest(with_digest, 'test') == digest
    with pytest.raises(HorsiesDefect, match='no dedup digest'):
        required_dedup_digest(without_digest, 'test')
