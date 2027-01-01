"""The four reasons of an unknown outcome, read from the refusal record of the core."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

import perennial
from perennial._catalog.wire_common import WireDecodeError
from perennial.core.refusals import decode_why_unknown

_AT = datetime(2026, 12, 25, 3, 30, tzinfo=UTC)


@pytest.mark.parametrize(
    ('record', 'expected'),
    [
        ({'kind': 'REPLY_LOST'}, perennial.ReplyLost()),
        ({'kind': 'WORK_ENDED_WITH_NO_ANSWER'}, perennial.WorkEndedWithNoAnswer()),
        (
            {
                'kind': 'REPEAT_REFUSED_FIRST_MAY_ARRIVE',
                'refusal': 'TASK_NOT_REGISTERED',
                'final_from': int(_AT.timestamp()) * 1_000_000,
            },
            perennial.RepeatRefusedFirstMayArrive(refusal=perennial.DeployCode.TASK_NOT_REGISTERED, final_from=_AT),
        ),
        (
            {
                'kind': 'REPEAT_REFUSED_FIRST_MAY_ARRIVE',
                'refusal': 'OPTIONS_OF_DEFINITION_DIFFER',
                'final_from': int(_AT.timestamp()) * 1_000_000,
            },
            perennial.RepeatRefusedFirstMayArrive(
                refusal=perennial.DeployCode.OPTIONS_OF_DEFINITION_DIFFER,
                final_from=_AT,
            ),
        ),
        (
            {
                'kind': 'REPEAT_REFUSED_FIRST_MAY_ARRIVE',
                'refusal': 'KEY_CONFLICT',
                'final_from': int(_AT.timestamp()) * 1_000_000,
            },
            perennial.RepeatRefusedFirstMayArrive(refusal='KEY_CONFLICT', final_from=_AT),
        ),
        (
            {'kind': 'REPEAT_REFUSED_FIRST_STILL_RUNS', 'refusal': 'RUN_LIMIT_FULL'},
            perennial.RepeatRefusedFirstStillRuns(refusal=perennial.ReasonCode.RUN_LIMIT_FULL),
        ),
        (
            {'kind': 'REPEAT_REFUSED_FIRST_STILL_RUNS', 'refusal': 'KEY_CONFLICT'},
            perennial.RepeatRefusedFirstStillRuns(refusal='KEY_CONFLICT'),
        ),
    ],
)
def test_each_reason_of_an_unknown_outcome_is_read(record: dict[str, str | int], expected: perennial.WhyUnknown) -> None:
    assert decode_why_unknown(record) == expected


@pytest.mark.parametrize(
    'record',
    [
        {'kind': 'ANOTHER'},
        {'kind': 'REPEAT_REFUSED_FIRST_STILL_RUNS', 'refusal': 'NO_SUCH_CODE'},
        {'kind': 'REPEAT_REFUSED_FIRST_MAY_ARRIVE', 'refusal': 'RUN_LIMIT_FULL'},
    ],
)
def test_a_record_that_the_client_does_not_know_is_refused(record: dict[str, str | int]) -> None:
    with pytest.raises(WireDecodeError):
        decode_why_unknown(record)
