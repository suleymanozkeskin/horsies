"""A fact that the core always gives, and that is missing, is a `HorsiesDefect` with its subject: no literal takes its place."""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, cast
from zoneinfo import ZoneInfo

import pytest

from horsies import (
    AsyncCallerTransaction,
    BuiltInCode,
    DatabaseStepResult,
    Ok,
    Retention,
    RunEndHookInput,
    Schedule,
    SchedulePattern,
    database_step_task,
)
from horsies._catalog import events as ev
from horsies._catalog import producer_metrics as pm_catalog
from horsies._catalog import wire_ops as wo
from horsies._context import _ChangeMember  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it
from horsies._context_calls import AsyncAttempt
from horsies._definitions import EndHook, Retry
from horsies._outcomes import NotSent, Sent
from horsies._reasons import (
    BatchItemKeyConflict,
    CallName,
    HorsiesDefect,
    InvalidCall,
    InvalidCallCode,
    ReasonSubject,
)
from horsies._runs import (
    AttemptFailed,
    CommandAppliedEvent,
    EncodedError,
    ErrorDataErased,
    EncodedValue,
    RanOnTestRuntime,
    TaskRunId,
    TaskRunRef,
    WorkerId,
)
from horsies.core import codec
from horsies.core.caller_tx import (
    _Statement,  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it
    _exec_generic_sync,  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it
    _generic_rowcount,  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it
)
from horsies.core.compile import _compile_code_schedule  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it
from horsies.core.durable import (
    _declared_signal_name,  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it
    _published_value_name,  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it
    workflow_hook_version,
)
from horsies.core.retry_wire import retry_declaration
from horsies.core.run_limit_key import limit_key_field, limit_key_json
from horsies.core.events_conv import _convert_workflow_notice  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it
from horsies.core.telemetry import _result_label  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it
from horsies.core.wire_reads import _decode_attempt_end  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it

_ENDED_AT = datetime(2026, 1, 1, tzinfo=timezone.utc)
_SUBJECT = ReasonSubject(call=CallName.SEND, target=None)


class _UndecoratedSignal:
    pass


def test_a_signal_class_without_a_declared_name_is_a_defect_with_the_subject() -> None:
    with pytest.raises(HorsiesDefect) as raised:
        _declared_signal_name(_UndecoratedSignal, 'ctx.wait_first')
    assert raised.value.subject == 'ctx.wait_first'
    assert '_UndecoratedSignal' in raised.value.cause


def test_a_published_change_member_without_a_value_name_is_a_defect() -> None:
    member = _ChangeMember[Any](kind='PUBLISHED', is_workflow=True, run_uuid=cast('Any', SimpleNamespace()), published_name=None)  # SAFETY: a `SimpleNamespace` stands in for the run id: the function under test reads only the published name
    with pytest.raises(HorsiesDefect) as raised:
        _published_value_name(member)
    assert 'published value name' in raised.value.cause


def test_a_published_change_member_gives_its_value_name() -> None:
    member = _ChangeMember[Any](kind='PUBLISHED', is_workflow=True, run_uuid=cast('Any', SimpleNamespace()), published_name='progress')  # SAFETY: a `SimpleNamespace` stands in for the run id: the function under test reads only the published name
    assert _published_value_name(member) == 'progress'


def test_a_workflow_end_hook_whose_target_is_no_workflow_is_a_defect() -> None:
    hook = EndHook('WORKFLOW_VERSION', cast('Any', SimpleNamespace(name='t')), None)  # SAFETY: a `SimpleNamespace` with a `name` stands in for a target that is no workflow: the hook refuses it by its type
    with pytest.raises(HorsiesDefect) as raised:
        workflow_hook_version(hook)
    assert raised.value.subject == 'end_hook'


def test_an_input_field_run_limit_without_a_key_function_is_a_defect() -> None:
    limit = SimpleNamespace(_scope='INPUT_FIELD', _key_fn=None, _limit=SimpleNamespace(_name='per_user'))
    with pytest.raises(HorsiesDefect) as raised:
        limit_key_json(cast('Any', limit), {'user': 'a'}, 'ctx.send')  # SAFETY: a `SimpleNamespace` with the members that the function reads stands in for a run limit with a missing key function or field
    assert raised.value.subject == 'ctx.send'
    assert 'per_user' in raised.value.cause


def test_an_input_field_run_limit_without_a_key_field_is_a_defect() -> None:
    limit = SimpleNamespace(_scope='INPUT_FIELD', _field=None, _limit=SimpleNamespace(_name='per_user'))
    with pytest.raises(HorsiesDefect) as raised:
        limit_key_field(cast('Any', limit), 'send')  # SAFETY: a `SimpleNamespace` with the members that the function reads stands in for a run limit with a missing key function or field
    assert 'per_user' in raised.value.cause


@pytest.mark.parametrize(
    ('end_kind', 'end_cause', 'outcome', 'missing'),
    [
        ('CANCELLED', {'kind': 'CANCEL'}, {}, 'code'),
        ('CANCELLED', {'kind': 'CANCEL', 'code': 'NOT_A_CAUSE'}, {}, 'NOT_A_CAUSE'),
        ('DEADLINE_PASSED', {'kind': 'DEADLINE'}, {}, 'code'),
        ('FAILED', {'kind': 'WORKFLOW_FAILURE', 'code': 'FAILED_BY_OPERATOR'}, {}, 'reason'),
        ('FAILED', {'kind': 'WORKFLOW_FAILURE', 'reason': 'x'}, {}, 'code'),
        ('FAILED', {'kind': 'STORED_ERROR'}, {'kind': 'ERROR'}, 'code'),
    ],
)
def test_a_hook_input_that_misses_a_fact_of_the_core_is_a_defect(
    end_kind: str, end_cause: dict[str, object], outcome: dict[str, object], missing: str  # SAFETY: the end cause and the outcome are the JSON objects that the core wrote into a hook input; each case drops one member
) -> None:
    with pytest.raises(HorsiesDefect) as raised:
        codec._decode_hook_end_value(  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it
            end_kind_str=end_kind, end_cause=end_cause, outcome=outcome, ended_at=_ENDED_AT, out_tp=object, err_tp=object
        )
    assert raised.value.subject == 'hook input'
    assert missing in raised.value.cause


def test_a_retry_policy_that_misses_the_delay_of_its_kind_is_a_defect() -> None:
    with pytest.raises(HorsiesDefect):
        retry_declaration(Retry(kind='FIXED', max_attempts=2))
    with pytest.raises(HorsiesDefect):
        retry_declaration(Retry(kind='EXPONENTIAL', max_attempts=2, max_delay=timedelta(seconds=5)))


def test_a_driver_result_without_an_integer_row_count_is_a_defect() -> None:
    with pytest.raises(HorsiesDefect):
        _generic_rowcount(object())
    with pytest.raises(HorsiesDefect):
        _generic_rowcount(SimpleNamespace(rowcount='3'))


def test_a_driver_that_cannot_tell_its_row_count_is_a_defect_and_a_non_negative_count_is_returned() -> None:
    with pytest.raises(HorsiesDefect) as raised:
        _generic_rowcount(SimpleNamespace(rowcount=-1))
    assert 'rowcount -1' in raised.value.cause
    assert _generic_rowcount(SimpleNamespace(rowcount=4)) == 4


# --- An absent fact of the core has its own form, never a made-up value.

_USER_ERROR_CODE = 'CARD_DECLINED'


def test_a_declared_error_with_no_data_reads_as_an_encoded_error_with_no_data() -> None:
    decoded = codec.decode_error_outcome(_USER_ERROR_CODE, None, None, {}, ended_at=_ENDED_AT, return_encoded=True)
    assert isinstance(decoded, Ok)
    error = cast('EncodedError', decoded.value)  # SAFETY: the decode with `return_encoded=True` gives an `EncodedError`; the assertions below read its members
    assert error.code == _USER_ERROR_CODE
    assert error.data is None


def test_a_declared_error_with_data_reads_as_an_encoded_error_with_its_text() -> None:
    decoded = codec.decode_error_outcome(_USER_ERROR_CODE, None, b'{"cents":5}', {}, ended_at=_ENDED_AT, return_encoded=True)
    assert isinstance(decoded, Ok)
    error = cast('EncodedError', decoded.value)  # SAFETY: the decode with `return_encoded=True` gives an `EncodedError`; the assertions below read its members
    assert error.data == EncodedValue(text='{"cents":5}', size_bytes=11)


def test_an_attempt_failed_with_a_declared_error_and_no_data_has_no_data() -> None:
    cause = wo.ReadAttemptsAnsAttemptsItemCauseDeclaredError(
        error=wo.ReadAttemptsAnsAttemptsItemCauseDeclaredErrorError(code=_USER_ERROR_CODE)
    )
    item = cast('Any', SimpleNamespace(cause=cause, error_data=None, ended_by='WORKER'))  # SAFETY: a `SimpleNamespace` with the members that `_decode_attempt_end` reads stands in for one attempt row of the core
    end = _decode_attempt_end(item, _ENDED_AT)
    assert isinstance(end, AttemptFailed)
    assert end.error.data is None


def test_an_attempt_failed_with_a_declared_error_and_erased_data_keeps_the_erased_state() -> None:
    cause = wo.ReadAttemptsAnsAttemptsItemCauseDeclaredError(
        error=wo.ReadAttemptsAnsAttemptsItemCauseDeclaredErrorError(code=_USER_ERROR_CODE)
    )
    erased = wo.ReadAttemptsAnsAttemptsItemErrorDataErased(
        erased=wo.ReadAttemptsAnsAttemptsItemErrorDataErasedErased(
            role='ERROR_DATA',
            root=wo.ReadAttemptsAnsAttemptsItemErrorDataErasedErasedRootTaskRun(id=uuid.uuid4()),
        )
    )
    item = cast('Any', SimpleNamespace(cause=cause, error_data=erased, ended_by='WORKER'))  # SAFETY: a `SimpleNamespace` with the members that `_decode_attempt_end` reads stands in for one attempt row of the core
    end = _decode_attempt_end(item, _ENDED_AT)
    assert isinstance(end, AttemptFailed)
    assert end.error.code == _USER_ERROR_CODE
    assert end.error.data == ErrorDataErased()


def test_an_attempt_stopped_at_a_stop_request_without_its_cancel_cause_is_a_defect() -> None:
    """The attempts read names the cancel cause of a stopped attempt, so the client never makes one up."""
    cause = wo.ReadAttemptsAnsAttemptsItemCauseStoppedAtStopRequest()
    item = cast('Any', SimpleNamespace(cause=cause, error_data=None, ended_by='WORKER'))  # SAFETY: a `SimpleNamespace` with the members that `_decode_attempt_end` reads stands in for one attempt row of the core
    with pytest.raises(HorsiesDefect, match='never as a stop request'):
        _decode_attempt_end(item, _ENDED_AT)


def test_a_failure_with_no_message_has_no_detail() -> None:
    decoded = codec.decode_error_outcome(BuiltInCode.UNHANDLED_EXCEPTION.value, None, None, {}, ended_at=_ENDED_AT)
    assert isinstance(decoded, Ok)
    assert cast('Any', decoded.value).reason.detail is None  # SAFETY: the decode gives a `NotCompleted` with a reason that has a `detail`; the assertion reads that member


def test_a_failure_with_a_message_has_that_text_as_detail_and_an_empty_message_stays_empty() -> None:
    for message in ('the worker died', ''):
        decoded = codec.decode_error_outcome(BuiltInCode.UNHANDLED_EXCEPTION.value, message, None, {}, ended_at=_ENDED_AT)
        assert isinstance(decoded, Ok)
        assert cast('Any', decoded.value).reason.detail == message  # SAFETY: the decode gives a `NotCompleted` with a reason that has a `detail`; the assertion reads that member


def test_a_command_applied_notice_with_no_reason_reads_with_no_reason() -> None:
    absent = ev.WorkflowRunNoticeCommandApplied(
        run=uuid.uuid4(), event_seq=1, action=cast('Any', 'CANCEL'), command=ev.CommandNoticeNoCommand(), reason=ev.OptionalReasonAbsent()  # SAFETY: the generated notice types its action as a closed catalog of texts; the test gives the text `CANCEL` as a plain string
    )
    present = ev.WorkflowRunNoticeCommandApplied(
        run=uuid.uuid4(), event_seq=2, action=cast('Any', 'CANCEL'), command=ev.CommandNoticeNoCommand(), reason=ev.OptionalReasonPresent(value='ops')  # SAFETY: the generated notice types its action as a closed catalog of texts; the test gives the text `CANCEL` as a plain string
    )
    assert cast('CommandAppliedEvent', _convert_workflow_notice(absent)).reason is None  # SAFETY: `_convert_workflow_notice` gives the command-applied event for a command-applied notice; the assertion reads its `reason`
    assert cast('CommandAppliedEvent', _convert_workflow_notice(present)).reason == 'ops'  # SAFETY: `_convert_workflow_notice` gives the command-applied event for a command-applied notice; the assertion reads its `reason`


def _attempt_of_worker(worker_id: int | None) -> AsyncAttempt:
    core_attempt = SimpleNamespace(task_run_id=str(uuid.uuid4()), worker_id=worker_id, origin=None, root_origin=None)
    return AsyncAttempt(cast('Any', core_attempt))  # SAFETY: a `SimpleNamespace` with the members that `AsyncAttempt` reads stands in for the core attempt


def test_an_attempt_of_the_test_runtime_names_the_test_runtime_as_its_worker() -> None:
    assert _attempt_of_worker(None).worker == RanOnTestRuntime()


def test_an_attempt_of_a_worker_names_that_worker() -> None:
    assert _attempt_of_worker(7).worker == WorkerId._from_int(7)  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it


def test_a_schedule_of_a_database_step_takes_the_default_retention_of_the_definitions() -> None:
    @database_step_task('db_target', timeout=timedelta(seconds=10), retry=Retry.none())
    async def db_target(tx: AsyncCallerTransaction, h: RunEndHookInput[int, int, object]) -> DatabaseStepResult[None]:
        _ = (tx, h)
        return Ok(None)

    schedule = Schedule(
        'db_nightly',
        target=cast('Any', db_target),  # SAFETY: a database step task is no `Task` of the type of `Schedule.target`; the test schedules one on purpose
        input=1,
        pattern=SchedulePattern.daily(hour=3, minute=0),
        timezone=ZoneInfo('UTC'),
        catch_up=1,
    )
    seen: list[tuple[str, Retention]] = []
    compiled = _compile_code_schedule(schedule, lambda family, ret: seen.append((family, ret)), Retention.days(9))
    assert compiled is not None
    target = cast('dict[str, object]', compiled['target'])  # SAFETY: a compiled schedule target is a plain JSON object of the bridge
    assert target['retention'] == {'kind': 'PERIOD', 'days': 9}
    assert seen == [('TASK', Retention.days(9))]


def test_a_schedule_that_names_its_retention_keeps_it_for_a_database_step() -> None:
    @database_step_task('db_target_kept', timeout=timedelta(seconds=10), retry=Retry.none())
    async def db_target_kept(tx: AsyncCallerTransaction, h: RunEndHookInput[int, int, object]) -> DatabaseStepResult[None]:
        _ = (tx, h)
        return Ok(None)

    schedule = Schedule(
        'db_nightly_kept',
        target=cast('Any', db_target_kept),  # SAFETY: a database step task is no `Task` of the type of `Schedule.target`; the test schedules one on purpose
        input=1,
        pattern=SchedulePattern.daily(hour=3, minute=0),
        timezone=ZoneInfo('UTC'),
        catch_up=1,
        retention=Retention.days(3),
    )
    compiled = _compile_code_schedule(schedule, lambda family, ret: None, Retention.days(9))
    assert compiled is not None
    assert cast('dict[str, object]', compiled['target'])['retention'] == {'kind': 'PERIOD', 'days': 3}  # SAFETY: a compiled schedule target is a plain JSON object of the bridge


class _FakeOutcome:
    pass


class _FakeReason:
    pass


def test_every_label_of_a_send_outcome_is_a_member_of_the_catalog_set() -> None:
    run: TaskRunRef[Any, Any, Any] = TaskRunRef(TaskRunId(uuid.uuid4()), task_name='charge')
    labels = {
        _result_label(Sent(run=run, already_sent=False)),
        _result_label(NotSent(reason=cast('Any', InvalidCall(code=InvalidCallCode.TEXT_NOT_UTF8, field='key', subject=_SUBJECT, detail='x')))),  # SAFETY: the reason is typed `Any` so that one `NotSent` takes the reason classes of any call, or a class that is no reason; `_result_label` reads the class of the reason
        _result_label(NotSent(reason=cast('Any', BatchItemKeyConflict(item=0, existing=TaskRunId(uuid.uuid4()), subject=_SUBJECT, detail='x')))),  # SAFETY: the reason is typed `Any` so that one `NotSent` takes the reason classes of any call, or a class that is no reason; `_result_label` reads the class of the reason
    }
    assert labels == {'ok', 'INVALID_CALL', 'KEY_CONFLICT'}
    assert labels <= set(pm_catalog.CALL_RESULT_VALUES)


def test_an_outcome_with_no_label_fails_loudly_and_does_not_get_the_invalid_call_label() -> None:
    with pytest.raises(AssertionError, match='_FakeOutcome'):
        _result_label(cast('Any', _FakeOutcome()))  # SAFETY: the class is no outcome of a send or a start: the test passes it on purpose


def test_a_reason_with_no_label_fails_loudly_and_does_not_get_the_invalid_call_label() -> None:
    with pytest.raises(AssertionError, match='_FakeReason'):
        _result_label(NotSent(reason=cast('Any', _FakeReason())))  # SAFETY: the reason is typed `Any` so that one `NotSent` takes the reason classes of any call, or a class that is no reason; `_result_label` reads the class of the reason


def test_a_driver_result_with_no_rows_no_list_and_no_row_count_is_a_defect() -> None:
    connection = SimpleNamespace(execute=lambda _sql, _params: object())  # pyright: ignore[reportUnknownLambdaType]  # SAFETY: the stand-in `execute` takes any arguments and returns a bare object: a driver result without rows, a list or a row count
    with pytest.raises(HorsiesDefect) as raised:
        # SAFETY: the stand-in connection has the `execute` member that `_exec_generic_sync` reads
        _exec_generic_sync(cast('Any', connection), _Statement(sql='select 1', named_sql='select 1', params=[], shape='ROWS'))
    assert raised.value.subject == 'caller_tx'


def test_a_signal_class_without_a_buffer_limit_is_a_defect() -> None:
    from horsies.core.compile import _declared_buffer_limit  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it

    with pytest.raises(HorsiesDefect) as raised:
        _declared_buffer_limit(_UndecoratedSignal)
    assert '_UndecoratedSignal' in raised.value.cause
