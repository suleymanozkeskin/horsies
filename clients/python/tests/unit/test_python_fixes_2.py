# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""Regression tests for the Python client review fixes (oc-4 findings and next-item fixes)."""

from __future__ import annotations

import dataclasses
import errno
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, cast

import pytest

import horsies
import horsies._catalog.wire_context as wc
import horsies._core as core
import horsies.core.durable as durable
from horsies import HorsiesDefect
from horsies._catalog import wire_ops as wo
from horsies._catalog.wire_common import RefusalRecord
from horsies._outcomes import Completed, EncodedValue, MaybeSent
from horsies._reasons import (
    CallName,
    DeadlineCause,
    LostReply,
    ReasonSubject,
    ReplyLost,
    RetryCondition,
)
from horsies._runs import AttemptEndedByHorsies, EndedBy
from horsies.core import codec
from horsies.core.caller_tx import (
    DatabaseStatementFailed,
    StatementRefusalCode,
    StatementRefusedByDatabase,
    StatementRefusedByHorsies,
    _encode_step_param,
    _unwrap_step_outcome,
)
from horsies.core.codec_failures import NoUnionBranch, TextNotUtf8
from horsies.core.deadline_scope import deadline_first_attempt_only
from horsies.core.events_conv import decode_origin_dict
from horsies.core.graph import _encode_hooks
from horsies.core.outcome_map import MaybeApplied, MaybeReaderRegistered, WriteVerb, failed_write
from horsies.core.refusals import CallAgainWire, ReadsTheStateWire, decode_refusal_from_record
from horsies.core.wire_kinds import wire_run_form, wire_run_id
from horsies.core.wire_reads import (
    _attempt_ended_by,
    _decode_attempt_end,
    decode_command_applied_reply,
)
from horsies.core.worker import child_main


def test_a_deadline_with_an_unknown_scope_is_a_defect() -> None:
    with pytest.raises(HorsiesDefect, match='TYPO'):
        horsies.Deadline(cast('Any', 'TYPO'), timedelta(seconds=1))  # SAFETY: a text that is no scope stands in for it, on purpose
    with pytest.raises(HorsiesDefect, match='TYPO'):
        deadline_first_attempt_only(cast('Any', SimpleNamespace(_scope='TYPO')), 'ctx.run_step')  # SAFETY: a text that is no scope stands in for it, on purpose


def test_an_unknown_end_hook_kind_or_a_non_workflow_target_is_a_defect() -> None:
    with pytest.raises(HorsiesDefect, match='UNKNOWN'):
        _encode_hooks(cast('Any', [SimpleNamespace(_kind='UNKNOWN', _target=SimpleNamespace(name='t'), _deadline=None)]))  # SAFETY: a list of stand-in hooks with the members that `_encode_hooks` reads
    with pytest.raises(HorsiesDefect, match='no workflow'):
        _encode_hooks(
            cast('Any', [SimpleNamespace(_kind='WORKFLOW_VERSION', _target=SimpleNamespace(name='t', version=1), _deadline=None)])  # SAFETY: a list of stand-in hooks with the members that `_encode_hooks` reads
        )


def test_an_unanswered_failed_context_reply_keeps_its_cause_as_a_defect(monkeypatch: pytest.MonkeyPatch) -> None:
    def _failed_reply(meta: bytes) -> wc.CtxUnansweredReply:
        _ = meta
        return wc.CtxUnansweredReplyFailed(
            error=wc.CtxUnansweredReplyFailedErrorQuarantine(detail='journal differs', reason='JOURNAL_MISMATCH')
        )

    monkeypatch.setattr(wc, 'decode_ctx_unanswered', _failed_reply)
    with pytest.raises(HorsiesDefect) as raised:
        durable._handle_unanswered(b'', b'', call=CallName.SEND)
    assert raised.value.subject == 'ctx.SEND'
    assert 'quarantined' in raised.value.cause and 'JOURNAL_MISMATCH' in raised.value.cause


def test_a_deadline_ended_attempt_keeps_its_code_and_ended_by_fact() -> None:
    ended_at = datetime(2026, 1, 1, tzinfo=timezone.utc)
    item = SimpleNamespace(
        cause=wo.ReadAttemptsAnsAttemptsItemCauseDeadline(cause='DEADLINE_PASSED_BEFORE_ATTEMPT'),
        ended_by='RECOVERY',
        ended_how=None,
        error_data=None,
    )
    end = _decode_attempt_end(cast('Any', item), ended_at)  # SAFETY: a stand-in row with the members that `_decode_attempt_end` reads
    assert isinstance(end, AttemptEndedByHorsies)
    assert end.code is DeadlineCause.DEADLINE_PASSED_BEFORE_ATTEMPT and end.ended_by is EndedBy.RECOVERY
    item.ended_by = None
    with pytest.raises(HorsiesDefect, match='ended_by'):
        _decode_attempt_end(cast('Any', item), ended_at)  # SAFETY: a stand-in row with the members that `_decode_attempt_end` reads
    item.ended_by = 'OTHER'
    with pytest.raises(HorsiesDefect, match='OTHER'):
        _decode_attempt_end(cast('Any', item), ended_at)  # SAFETY: a stand-in row with the members that `_decode_attempt_end` reads
    with pytest.raises(HorsiesDefect, match='ended_by'):
        _attempt_ended_by(None)


def test_an_unhandled_command_applied_answer_is_a_defect_and_not_already_applied() -> None:
    with pytest.raises(HorsiesDefect, match='neither applied nor already'):
        decode_command_applied_reply(True, b'', b'', lambda _meta, _values: SimpleNamespace())

    class ReadThingAnsApplied:
        applied_at = None

    with pytest.raises(HorsiesDefect, match='no applied_at'):
        decode_command_applied_reply(True, b'', b'', lambda _meta, _values: ReadThingAnsApplied())


def test_an_origin_with_no_stored_form_or_unknown_closed_fact_is_a_defect() -> None:
    with pytest.raises(HorsiesDefect, match='NO_LONGER_STORED'):
        decode_origin_dict({'kind': 'NO_LONGER_STORED'})
    run_id = uuid.uuid4()
    with pytest.raises(HorsiesDefect, match='WHAT'):
        decode_origin_dict({'kind': 'SENT_BY_RUN', 'run_id': str(run_id), 'run_kind': 'WHAT', 'step': None})
    with pytest.raises(HorsiesDefect, match='not an integer'):
        decode_origin_dict({'kind': 'END_HOOK_OF', 'run_id': str(run_id), 'step': '1'})
    with pytest.raises(HorsiesDefect, match='neither task nor workflow'):
        wire_run_id('other', run_id, 'test')
    with pytest.raises(HorsiesDefect, match='neither GRAPH nor DURABLE_FUNCTION'):
        wire_run_form('OTHER', 'test')


def test_the_graph_outcome_fast_path_decodes_only_members_of_the_declared_union() -> None:
    decoded = codec.decode_parsed({'kind': 'skipped', 'node_id': 'n'}, Completed[int] | int)
    assert isinstance(decoded, horsies.Err) and isinstance(decoded.error, NoUnionBranch), decoded


def test_encoded_value_bytes_that_are_not_utf8_are_refused_with_the_byte_offset() -> None:
    with pytest.raises(HorsiesDefect, match='byte 3'):
        codec.make_encoded_value(b'abc\xff')
    decoded = codec.decode_bytes(b'abc\xff', EncodedValue)
    assert isinstance(decoded, horsies.Err)
    assert isinstance(decoded.error, TextNotUtf8) and decoded.error.offset == 3
    encoded_err = codec.decode_error_outcome('MY_ERROR', None, b'\xff', {}, return_encoded=True)
    assert isinstance(encoded_err, horsies.Err)
    assert isinstance(encoded_err.error, TextNotUtf8) and encoded_err.error.offset == 0


def test_an_outcome_unknown_call_again_is_its_own_wire_state_and_maybe_reason() -> None:
    record = RefusalRecord(
        refusal_class='OutcomeUnknownCallAgain',
        code='',
        retry=RetryCondition.SAME_CALL_AGAIN.value,
        call=CallName.SEND.value,
        target=None,
        detail='the reply was lost',
        field=None,
        payload={},
    )
    refusal = decode_refusal_from_record(record)
    assert isinstance(refusal, CallAgainWire)
    outcome = failed_write(refusal, WriteVerb.REGISTER_READER, decoder=lambda r: r)
    assert isinstance(outcome, MaybeReaderRegistered)
    assert outcome.reason.retry is RetryCondition.SAME_CALL_AGAIN


def test_an_outcome_unknown_reads_the_state_is_the_maybe_of_a_command_with_no_text_for_a_repeat() -> None:
    record = RefusalRecord(
        refusal_class='OutcomeUnknownReadsTheState',
        code='OUTCOME_UNKNOWN_READS_THE_STATE',
        retry=RetryCondition.SAME_CALL_READS_THE_STATE.value,
        call=CallName.PAUSE_QUEUE.value,
        target=None,
        detail='lost',
        field=None,
        payload={},
    )
    refusal = decode_refusal_from_record(record)
    assert isinstance(refusal, ReadsTheStateWire)
    outcome = failed_write(refusal, WriteVerb.APPLY, decoder=lambda r: r)
    assert isinstance(outcome, MaybeApplied)
    assert outcome.reason.retry is RetryCondition.SAME_CALL_READS_THE_STATE


def test_a_maybe_outcome_without_the_core_text_refuses_to_text_instead_of_returning_empty() -> None:
    maybe = MaybeSent(
        reason=LostReply(retry=RetryCondition.SAME_CALL_AGAIN, why=ReplyLost(), subject=ReasonSubject(call=CallName.SEND, target=None), detail='lost'),
        run=cast('Any', object()),  # SAFETY: `object()` stands in for the run: the test does not read it
    )
    with pytest.raises(HorsiesDefect, match='no text form'):
        maybe.to_text()


def test_database_step_refusals_are_typed_errors_with_their_codes() -> None:
    with pytest.raises(DatabaseStatementFailed) as naive:
        _encode_step_param(datetime(2026, 1, 1))
    assert naive.value.cause == StatementRefusedByHorsies(StatementRefusalCode.TIME_ZONE_MISSING)
    with pytest.raises(DatabaseStatementFailed) as unsupported:
        _encode_step_param(object())
    assert unsupported.value.cause == StatementRefusedByHorsies(StatementRefusalCode.PARAMETER_REFUSED)
    with pytest.raises(DatabaseStatementFailed) as refused:
        _unwrap_step_outcome({'kind': 'REFUSED', 'refusal': 'NO_OPEN_STEP', 'message': 'no open step'})
    assert refused.value.cause == StatementRefusedByHorsies(StatementRefusalCode.NO_OPEN_STEP)
    with pytest.raises(DatabaseStatementFailed) as failed:
        _unwrap_step_outcome({'kind': 'FAILED', 'failure': 'SERVER_REFUSED', 'message': 'duplicate key', 'sqlstate': '23505'})
    assert failed.value.cause == StatementRefusedByDatabase('23505')


def test_the_replay_report_has_no_groups_field() -> None:
    assert 'groups' not in {field.name for field in dataclasses.fields(horsies.ReplayReport)}


def test_a_child_boot_failure_chooses_the_core_cause_and_encodes_its_frame() -> None:
    assert child_main._boot_failure_cause(OSError(errno.EMFILE, 'too many files')) == ('RESOURCE_SHORTAGE', 'EMFILE')
    assert child_main._boot_failure_cause(OSError(errno.EINVAL, 'bad')) == ('TASK_LOOP_CREATE_FAILED', None)
    assert child_main._boot_failure_cause(OSError(errno.EMFILE, 'too many files'), 'APP_LOAD_FAILED') == ('RESOURCE_SHORTAGE', 'EMFILE')
    assert child_main._boot_failure_cause(ImportError('no module'), 'APP_LOAD_FAILED') == ('APP_LOAD_FAILED', None)
    frame = core.encode_boot_failed_frame('RESOURCE_SHORTAGE', 'EMFILE', 'OSError', 'too many files')
    assert isinstance(frame, bytes) and len(frame) > 0
    with pytest.raises(ValueError, match='unknown boot failure cause'):
        core.encode_boot_failed_frame('NOT_A_CAUSE', None, 'E', 'd')


def test_a_blueprint_answer_without_nodes_or_a_node_body_is_a_defect() -> None:
    from horsies.core.compile import _blueprint_targets

    with pytest.raises(HorsiesDefect, match='nodes'):
        _blueprint_targets('{}', ('graph', 1))
    with pytest.raises(HorsiesDefect, match='body'):
        _blueprint_targets('{"nodes":[{"node_id":"n"}]}', ('graph', 1))
    with pytest.raises(HorsiesDefect, match='neither an object nor a text'):
        _blueprint_targets('{"nodes":[{"node_id":"n","body":1}]}', ('graph', 1))
    assert _blueprint_targets('{"nodes":[{"node_id":"n","body":"JOIN"}]}', ('graph', 1)) == []


def test_a_lone_surrogate_in_another_definition_text_is_text_not_utf8() -> None:

    @horsies.task(
        'pyfix_bad_published',
        execution=horsies.Execution.SHARED,
        timeout=timedelta(seconds=5),
        cancel_grace=timedelta(seconds=1),
        retry=horsies.Retry.none(),
        retention=horsies.Retention.days(7),
        published=(horsies.PublishedValue('p\ud800', int),),
    )
    async def bad_published(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int]:
        _ = attempt
        return horsies.Ok(value)

    result = horsies.check(horsies.Definitions(tasks=(bad_published,)))
    assert isinstance(result, horsies.Err) and isinstance(result.error, horsies.InvalidConfig), result
    assert [(problem.code, problem.subject.text) for problem in result.error.problems] == [
        (horsies.CheckProblemCode.TEXT_NOT_UTF8, 'task pyfix_bad_published published value name')
    ]
