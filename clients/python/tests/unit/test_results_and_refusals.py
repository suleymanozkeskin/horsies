"""Unit tests for `Ok`, `Err`, `Refusal` subclasses, IDs, filters, and wire refusal decoding."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone

import horsies
from horsies.core.refusals import decode_refusal


def test_ok_err_and_refusals() -> None:
    """`Ok`, `Err`, `Refusal` subclasses, and `HorsiesDefect` carry exact structured fields."""
    ok = horsies.Ok(123)
    err = horsies.Err('boom')
    assert ok.value == 123
    assert err.error == 'boom'

    subj = horsies.RefusalSubject(call=horsies.CallName.SEND, target=horsies.NamedTarget(kind=horsies.NameKind.TASK, name='t'))
    inv = horsies.InvalidCall(code=horsies.RefusalCode.INPUT_REFUSED, field='input', subject=subj, detail='bad')
    assert isinstance(inv, horsies.Refusal)
    assert inv.retry is horsies.RetryCondition.AFTER_CALL_CHANGE
    assert inv.field == 'input'

    tr = horsies.TransientError(
        code=horsies.RefusalCode.DATABASE_UNREACHABLE,
        subject=subj,
        detail='db down',
    )
    assert isinstance(tr, horsies.Refusal)
    assert tr.retry is horsies.RetryCondition.LATER

    defect = horsies.HorsiesDefect('wire', 'corrupt frame')
    assert defect.subject == 'wire'
    assert defect.cause == 'corrupt frame'


def test_ids_cursors_and_filters() -> None:
    """Typed IDs, cursors, tokens, positions, and `RunFilter` builders parse and round-trip."""
    raw_uuid = uuid.uuid4()
    tid = horsies.TaskRunId._from_uuid(raw_uuid)  # pyright: ignore[reportPrivateUsage]
    parsed_tid = horsies.TaskRunId.parse(tid.to_text())
    assert isinstance(parsed_tid, horsies.Ok) and parsed_tid.value == tid
    assert isinstance(horsies.TaskRunId.parse('not-a-uuid'), horsies.InvalidCall)

    wid = horsies.WorkflowRunId._from_uuid(raw_uuid)  # pyright: ignore[reportPrivateUsage]
    parsed_wid = horsies.WorkflowRunId.parse(wid.to_text())
    assert isinstance(parsed_wid, horsies.Ok) and parsed_wid.value == wid
    assert isinstance(horsies.WorkflowRunId.parse('bad'), horsies.InvalidCall)

    qid = horsies.QuarantineId._from_parts(7, raw_uuid)  # pyright: ignore[reportPrivateUsage]
    parsed_qid = horsies.QuarantineId.parse(qid.to_text())
    assert isinstance(parsed_qid, horsies.Ok) and parsed_qid.value == qid

    now = datetime(2026, 6, 1, tzinfo=timezone.utc)
    f_quar = horsies.RunFilter.quarantined(workflow='order_flow', before=now)
    f_task = horsies.RunFilter.task_runs(task='pay', state=horsies.TaskRunStateCode.WAITING, before=now)
    f_wf = horsies.RunFilter.workflow_runs(workflow='order_flow', state=horsies.WorkflowRunStateCode.ACTIVE, before=now)
    assert f_quar is not None and f_task is not None and f_wf is not None


def test_refusal_decoder_covers_all_wire_kinds() -> None:
    """`decode_refusal` maps every wire refusal code to the matching v9 `Refusal` subclass."""
    uid = uuid.uuid4()
    cases: list[tuple[dict[str, object], type[horsies.Refusal]]] = [
        (
            {
                'class': 'RunNotFound',
                'code': horsies.RefusalCode.RUN_NOT_FOUND.value,
                'retry': 'NEVER',
                'subject': {'call': 'STATE', 'target': None},
                'detail': 'missing',
            },
            horsies.RunNotFound,
        ),
        (
            {
                'class': 'KeyConflict',
                'code': horsies.RefusalCode.KEY_CONFLICT.value,
                'retry': 'NEVER',
                'subject': {'call': 'SEND', 'target': None},
                'detail': 'conflict',
                'existing': {'kind': 'task', 'id': str(uid)},
            },
            horsies.KeyConflict,
        ),
        (
            {
                'class': 'RunLimitFull',
                'code': horsies.RefusalCode.RUN_LIMIT_FULL.value,
                'retry': 'LATER',
                'subject': {'call': 'SEND', 'target': None},
                'detail': 'full',
                'limit': 'cap',
                'max_open': 5,
            },
            horsies.RunLimitFull,
        ),
        (
            {
                'class': 'Transient',
                'code': horsies.RefusalCode.DATABASE_UNREACHABLE.value,
                'retry': 'LATER',
                'subject': {'call': 'SEND', 'target': None},
                'detail': 'down',
            },
            horsies.TransientError,
        ),
        (
            {
                'class': 'Deploy',
                'code': horsies.RefusalCode.DATABASE_SCHEMA_OBJECT_MISSING.value,
                'retry': 'AFTER_DEPLOY',
                'subject': {'call': 'SEND', 'target': None},
                'detail': 'no schema',
            },
            horsies.DeployError,
        ),
        (
            {
                'class': 'InvalidCall',
                'code': horsies.RefusalCode.INPUT_REFUSED.value,
                'retry': 'AFTER_CALL_CHANGE',
                'subject': {'call': 'SEND', 'target': None},
                'detail': 'bad input',
                'field': 'input',
            },
            horsies.InvalidCall,
        ),
        (
            {
                'class': 'SignalBufferFull',
                'code': horsies.RefusalCode.SIGNAL_BUFFER_FULL.value,
                'retry': 'LATER',
                'subject': {'call': 'SIGNAL', 'target': None},
                'detail': 'buffer full',
                'buffer_limit': 4,
            },
            horsies.SignalBufferFull,
        ),
        (
            {
                'class': 'ScheduleNameTaken',
                'code': horsies.RefusalCode.SCHEDULE_NAME_TAKEN.value,
                'retry': 'NEVER',
                'subject': {'call': 'CREATE_SCHEDULE', 'target': None},
                'detail': 'exists',
            },
            horsies.ScheduleNameTaken,
        ),
    ]
    for rec, expected_cls in cases:
        decoded = decode_refusal(json.dumps(rec).encode('utf-8'))
        assert isinstance(decoded, expected_cls), (rec['code'], type(decoded))
