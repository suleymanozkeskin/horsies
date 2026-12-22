"""The caller of `serve` gets the cause and the time of a stop, and a refusal, as the core names them. `horsies worker`
prints the cause and the time. No core runs: the answers of the core are given as the bridge gives them."""

from __future__ import annotations

import json
import sys
import types
from datetime import datetime, timedelta, timezone

import pytest

import horsies
from horsies._app import decode_serve_outcome
from horsies.core import cli

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_STOPPED_AT = datetime(2026, 6, 1, 12, 30, 15, 123456, tzinfo=timezone.utc)
_CAUSES = [horsies.WorkerStopCause.STOP_SIGNAL, horsies.WorkerStopCause.DRAIN_REQUEST]


@pytest.mark.parametrize('cause', _CAUSES)
def test_a_stop_keeps_its_cause_and_its_time_to_the_microsecond(cause: horsies.WorkerStopCause) -> None:
    stopped_at_us = (_STOPPED_AT - _EPOCH) // timedelta(microseconds=1)
    answer = decode_serve_outcome({'ok': True, 'cause': cause.value, 'stopped_at_us': stopped_at_us})
    assert isinstance(answer, horsies.Ok), answer
    assert (answer.value.cause, answer.value.stopped_at) == (cause, _STOPPED_AT)


def test_a_refusal_keeps_its_class_its_code_and_its_text() -> None:
    record = {
        'class': 'InvalidCall',
        'code': 'WORKER_CONFIG_MISSING',
        'retry': 'AFTER_CALL_CHANGE',
        'subject': {'call': 'SERVE', 'target': None},
        'detail': 'the client was created with no worker configuration',
        'field': 'worker',
    }
    answer = decode_serve_outcome({'ok': False, 'refusal_meta': json.dumps(record).encode()})
    assert isinstance(answer, horsies.Err) and isinstance(answer.error, horsies.InvalidCall), answer
    assert answer.error.code is horsies.InvalidCallCode.WORKER_CONFIG_MISSING
    assert (answer.error.subject.call, answer.error.detail) == (horsies.CallName.SERVE, record['detail'])


@pytest.mark.parametrize('cause', _CAUSES)
def test_horsies_worker_prints_the_cause_and_the_time_of_the_stop(
    cause: horsies.WorkerStopCause, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def serve(_app: horsies.Horsies) -> horsies.Ok[horsies.WorkerStopped]:
        return horsies.Ok(horsies.WorkerStopped(cause=cause, stopped_at=_STOPPED_AT))

    def close(_app: horsies.Horsies, *_raised: object) -> None:
        return None

    monkeypatch.setattr(horsies.Horsies, 'serve', serve)
    monkeypatch.setattr(horsies.Horsies, '__exit__', close)
    module = types.ModuleType('module_of_a_stopped_app')
    # The app has no core: the command only serves it and closes it, and both methods are replaced above.
    # SAFETY: `module` is a `types.ModuleType` stand-in for the module of the user, which has an `app`
    module.app = object.__new__(horsies.Horsies)  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, module.__name__, module)
    assert cli.main(['worker', f'{module.__name__}:app']) == cli.EXIT_OK
    assert capsys.readouterr().out == f'worker stopped ({cause.value}) at 2026-06-01T12:30:15.123456+00:00\n'
