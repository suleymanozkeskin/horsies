"""A run failed with an error code that the definition of the reader does not declare: a newer worker added the error, or a
newer reader removed it. The value is in the database and is right; the reader needs another deployment to read it. So the
answer is `NotRead(DeployError(RUN_ERROR_CODE_UNKNOWN))` with the code, never a defect of Perennial."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, cast

import pytest

import perennial
from perennial.core.codec import decode_error_outcome
from perennial.core.codec_failures import ErrorCodeNotDeclared
from tests.json_values import JsonObject
from tests.wire_answer_calls import CALLS, CoreStandIn, SampleError, outcome_of, surface_over
from tests.wire_answer_samples import WireReplyBytes

_RUN = '0192f6b0-0000-7000-8000-0000000000a1'
_AT = 1_700_000_000_000_000
_NEW_CODE = 'CARD_EXPIRED'


def _failed_task_run() -> JsonObject:
    end: JsonObject = {
        'task_run_id': _RUN,
        'origin': 'SEND',
        'outcome': 'FAILED',
        'ended_by': 'WORKER',
        'ended_at': _AT,
        'cause': {'kind': 'declared_error', 'error': {'code': _NEW_CODE}},
        'error_code': _NEW_CODE,
        'error_data': {'kind': 'decoded', 'value': {'offset': 0, 'length': 11}},
    }
    return {'kind': 'ended', 'end': end}


def test_a_wait_for_a_run_that_failed_with_an_undeclared_error_names_the_code() -> None:
    reply = WireReplyBytes(json.dumps({'answer': _failed_task_run()}).encode('utf-8'), b'{"why":"x"}')
    outcome = outcome_of(CALLS['wait_task_run']['app.wait.task'](surface_over(CoreStandIn(True, reply))))
    assert isinstance(outcome, perennial.NotRead), outcome
    # SAFETY: every `NotRead` has a reason; the test reads the members of a deploy error
    reason = cast('Any', outcome).reason
    assert reason.code is perennial.DeployCode.RUN_ERROR_CODE_UNKNOWN, outcome
    assert _NEW_CODE in str(reason.detail)


@pytest.mark.parametrize('data', [None, b'{"why":"x"}'])
def test_the_decode_of_an_undeclared_error_is_a_failure_that_names_the_code(data: bytes | None) -> None:
    decoded = decode_error_outcome(
        _NEW_CODE, 'text', data, {'SAMPLE_ERROR': SampleError}, ended_at=datetime(2026, 12, 1, tzinfo=timezone.utc)
    )
    assert decoded == perennial.Err(ErrorCodeNotDeclared(_NEW_CODE))
