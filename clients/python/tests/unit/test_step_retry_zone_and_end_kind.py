"""The retry policy that inline and database steps send to the core, the time zone of a schedule, an unknown end kind,
and the nodes that `outcomes_of` and `values_of` take."""

from __future__ import annotations

import datetime
import json
from datetime import timedelta
from typing import Any, cast
from zoneinfo import ZoneInfo

import pytest

import perennial
from perennial._catalog import wire_context as wc
from perennial.core.durable import _end_kind_from_wf_state  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it
from perennial.core.retry_wire import stored_step_options


class FeeBusy(perennial.Error, code='FEE_BUSY'):
    entry_id: str


def test_a_fixed_policy_is_stored_in_the_form_that_the_core_reads() -> None:
    retry = perennial.Retry.fixed(max_attempts=3, delay=timedelta(seconds=2), on=(FeeBusy,), jitter_pct=10)
    text = stored_step_options(retry, timedelta(seconds=30))
    assert text is not None
    assert json.loads(text) == {
        'retry_policy': {
            'max_retries': 2,
            'intervals_micros': [2_000_000],
            'backoff_strategy': 'fixed',
            'jitter_percent': 10,
            'retry_for': ['FEE_BUSY'],
        },
        'good_until': None,
        'timeout_micros': 30_000_000,
    }


def test_an_exponential_policy_is_stored_with_its_base_and_its_cap() -> None:
    retry = perennial.Retry.exponential(
        max_attempts=4, base=timedelta(seconds=1), max_delay=timedelta(seconds=8), jitter_pct=0, on=(FeeBusy,)
    )
    text = stored_step_options(retry, timedelta(seconds=5))
    assert text is not None
    policy = json.loads(text)['retry_policy']
    assert policy == {
        'max_retries': 3,
        'intervals_micros': [1_000_000],
        'backoff_strategy': 'exponential',
        'jitter_percent': 0,
        'max_delay_micros': 8_000_000,
        'retry_for': ['FEE_BUSY'],
    }


def test_a_task_with_no_retry_stores_no_options() -> None:
    assert stored_step_options(perennial.Retry.none(), timedelta(seconds=5)) is None


def test_an_inline_step_with_a_policy_goes_to_the_core_by_the_options_of_its_task() -> None:
    from perennial.core.durable import _inline_step_retry, _database_step_retry  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it

    retry = perennial.Retry.fixed(max_attempts=3, delay=timedelta(seconds=1), on=(FeeBusy,))
    with_policy = cast('Any', type('T', (), {'_retry': retry, '_timeout': timedelta(seconds=9)})())  # SAFETY: a stand-in object with a `_retry` and a `_timeout` takes the place of a step definition
    without = cast('Any', type('T', (), {'_retry': perennial.Retry.none(), '_timeout': timedelta(seconds=9)})())  # SAFETY: a stand-in object with a `_retry` and a `_timeout` takes the place of a step definition
    inline = _inline_step_retry(with_policy)
    database = _database_step_retry(with_policy)
    assert isinstance(inline, wc.CtxRunInlineStepReqConfigRetryByTaskOptions)
    assert isinstance(database, wc.CtxRunDatabaseStepReqConfigRetryByTaskOptions)
    assert json.loads(inline.options)['retry_policy']['max_retries'] == 2
    assert inline.options == database.options
    assert isinstance(_inline_step_retry(without), wc.CtxRunInlineStepReqConfigRetryNoRetry)
    assert isinstance(_database_step_retry(without), wc.CtxRunDatabaseStepReqConfigRetryNoRetry)


def test_an_unknown_workflow_end_state_is_a_defect_with_its_subject_and_text() -> None:
    with pytest.raises(perennial.PerennialDefect) as raised:
        _end_kind_from_wf_state('SOMETHING_NEW', 'ctx.request_end')
    assert 'ctx.request_end' in str(raised.value)
    assert 'SOMETHING_NEW' in str(raised.value)


def test_the_known_workflow_end_states_read_as_their_kinds() -> None:
    assert _end_kind_from_wf_state('EXPIRED', 'x') is perennial.RunEndKind.DEADLINE_PASSED
    assert _end_kind_from_wf_state('COMPLETED', 'x') is perennial.RunEndKind.COMPLETED
    assert _end_kind_from_wf_state('CANCELLED', 'x') is perennial.RunEndKind.CANCELLED


def test_a_pattern_refuses_a_time_zone_with_no_iana_name_with_the_missing_code() -> None:
    pattern = perennial.SchedulePattern.daily(hour=3, minute=0)
    start = datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC)
    refused = pattern.fire_times(cast('Any', datetime.UTC), start, start + timedelta(days=3), 5)  # SAFETY: `datetime.UTC` is a `timezone`, no `ZoneInfo`: the test passes it on purpose
    assert isinstance(refused, perennial.Err)
    assert refused.error.code is perennial.InvalidCallCode.TIME_ZONE_MISSING
    assert refused.error._field == 'timezone'  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it
    accepted = pattern.fire_times(ZoneInfo('UTC'), start, start + timedelta(days=3), 5)
    assert isinstance(accepted, perennial.Ok)
    assert len(accepted.value) == 3


def test_a_code_schedule_with_a_time_zone_that_has_no_iana_name_is_a_defect_at_construction() -> None:
    @perennial.task(
        'zone_task',
        execution=perennial.Execution.SHARED,
        queue=perennial.Queue('zone_q', priority=1),
        cancel_grace=timedelta(seconds=1),
        timeout=timedelta(seconds=10),
        retry=perennial.Retry.none(),
        retention=perennial.Retention.days(7),
    )
    async def zone_task(attempt: perennial.AsyncAttempt, number: int) -> perennial.TaskResult[int]:
        _ = attempt
        return perennial.Ok(number)

    with pytest.raises(perennial.PerennialDefect) as raised:
        perennial.Schedule(
            'zone_nightly',
            target=zone_task,
            input=1,
            pattern=perennial.SchedulePattern.daily(hour=3, minute=0),
            timezone=cast('Any', datetime.UTC),  # SAFETY: `datetime.UTC` is a `timezone`, no `ZoneInfo`: the test passes it on purpose
            catch_up=1,
        )
    assert 'Schedule' in str(raised.value)
    assert 'IANA' in str(raised.value)
