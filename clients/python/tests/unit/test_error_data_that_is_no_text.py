"""The stored data of the error of an attempt that is no UTF-8 text: a value codec of the app that has another key gives
such bytes. `app.attempts` gives the data as text, so it answers `NotRead` with the reason, and never raises a defect."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

import pytest

from perennial import AttemptEnded, AttemptFailed, DeployCode, DeployError, EncodedValue, Found, NotRead
from perennial._catalog import wire_ops as wo
from perennial.core.wire_reads import decode_attempts_reply

_AT = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _failed_attempt(error_data: bytes) -> wo.ReadAttemptsAnsAttemptsItem:
    return wo.ReadAttemptsAnsAttemptsItem(
        attempt=1,
        status=wo.ReadAttemptsAnsAttemptsItemStatusFinal(end='FAILED'),
        claims=1,
        worker_id=1,
        claimed_at=_AT,
        began_at=_AT,
        ended_at=_AT,
        ended_by='WORKER',
        cause=wo.ReadAttemptsAnsAttemptsItemCauseDeclaredError(
            error=wo.ReadAttemptsAnsAttemptsItemCauseDeclaredErrorError(code='DECLINED')
        ),
        error_code='DECLINED',
        error_data=wo.ReadAttemptsAnsAttemptsItemErrorDataDecoded(value=error_data),
    )


def _answer_with(monkeypatch: pytest.MonkeyPatch, *attempts: wo.ReadAttemptsAnsAttemptsItem) -> None:
    """The core answers the read of the attempts with `attempts`."""

    def decoded(meta: bytes, values: bytes) -> wo.ReadAttemptsAns:
        _ = (meta, values)
        return wo.ReadAttemptsAns(task_run_id=uuid.UUID(int=1), attempts=attempts)

    monkeypatch.setattr(wo, 'decode_read_attempts_answer', decoded)


def test_error_data_that_is_no_text_answers_not_read_with_the_reason(monkeypatch: pytest.MonkeyPatch) -> None:
    _answer_with(monkeypatch, _failed_attempt(b'{"cents":5}'), _failed_attempt(b'\xff\xfe'))
    answer = decode_attempts_reply(True, b'', b'')
    assert isinstance(answer, NotRead) and isinstance(answer.reason, DeployError), answer
    assert answer.reason.code is DeployCode.RUN_VALUE_UNREADABLE


def test_error_data_that_is_text_is_the_data_of_the_error(monkeypatch: pytest.MonkeyPatch) -> None:
    _answer_with(monkeypatch, _failed_attempt(b'{"cents":5}'))
    answer = decode_attempts_reply(True, b'', b'')
    assert isinstance(answer, Found), answer
    (attempt,) = answer.value
    assert isinstance(attempt, AttemptEnded) and isinstance(attempt.end, AttemptFailed), attempt
    assert attempt.end.error.data == EncodedValue(text='{"cents":5}', size_bytes=11)
