"""Tests for `decode_install_outbox_reply`: real return type, no suppression, and defect on unexpected reason."""

from __future__ import annotations

import json
import pathlib
import typing

import pytest

from perennial._outcomes import OutboxInstallOutcome, OutboxNotInstalled
from perennial._reasons import PerennialDefect, InvalidCall, InvalidCallCode
from perennial.core.wire_reads import decode_install_outbox_reply

_WIRE_READS_PATH = pathlib.Path(__file__).resolve().parents[2] / 'perennial' / 'core' / 'wire_reads.py'


def test_decode_install_outbox_reply_has_real_return_type_and_no_suppression() -> None:
    hints = typing.get_type_hints(decode_install_outbox_reply)
    assert hints['return'] is not typing.Any
    assert hints['return'] == OutboxInstallOutcome
    source = _WIRE_READS_PATH.read_text(encoding='utf-8')
    assert 'no-any-returns' not in source


def test_decode_install_outbox_reply_decodes_invalid_call_and_rejects_unexpected_reason() -> None:
    invalid_meta = json.dumps(
        {
            'class': 'InvalidCall',
            'code': InvalidCallCode.APP_DATABASE_NOT_IN_CONFIG.value,
            'retry': 'AFTER_CALL_CHANGE',
            'subject': {'call': 'INSTALL_OUTBOX', 'target': None},
            'field': 'DATABASE',
            'detail': 'unknown app database',
        }
    ).encode('utf-8')
    outcome = decode_install_outbox_reply(False, invalid_meta, b'')
    assert isinstance(outcome, OutboxNotInstalled)
    assert isinstance(outcome.reason, InvalidCall)
    assert outcome.reason.code is InvalidCallCode.APP_DATABASE_NOT_IN_CONFIG

    unexpected_meta = json.dumps(
        {
            'class': 'RunAlreadyEnded',
            'code': 'RUN_ALREADY_ENDED',
            'retry': 'NEVER',
            'subject': {'call': 'INSTALL_OUTBOX', 'target': None},
            'detail': 'unexpected refusal for install_outbox',
        }
    ).encode('utf-8')
    with pytest.raises(PerennialDefect):
        _ = decode_install_outbox_reply(False, unexpected_meta, b'')
