"""`check` gives each cause of a refused schedule pattern its own code."""

from __future__ import annotations

from datetime import timedelta
from zoneinfo import ZoneInfo

import pytest

import perennial
from perennial import CheckProblemCode, Definitions, Err, Execution, Ok, Retention, Schedule, SchedulePattern, ScheduleSet


@perennial.task(
    'pattern_task',
    execution=Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=Retention.days(7),
)
async def _task(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return Ok(value)


def _codes_of(pattern: SchedulePattern) -> set[CheckProblemCode]:
    schedule = Schedule('s', target=_task, input=1, pattern=pattern, timezone=ZoneInfo('UTC'), catch_up=1)
    checked = perennial.check(Definitions(tasks=(_task,), schedules=ScheduleSet('test', (schedule,))))
    assert isinstance(checked, Err), checked
    return {problem.code for problem in checked.error.problems}


@pytest.mark.parametrize('expression', ['not a valid cron', '* * * *', '*/x * * * *'])
def test_a_malformed_cron_expression_is_cron_expression_malformed(expression: str) -> None:
    assert _codes_of(SchedulePattern.cron(expression)) == {CheckProblemCode.CRON_EXPRESSION_MALFORMED}


def test_a_cron_number_outside_its_range_stays_value_out_of_bound() -> None:
    assert _codes_of(SchedulePattern.cron('99 * * * *')) == {CheckProblemCode.VALUE_OUT_OF_BOUND}


@pytest.mark.parametrize('every', [timedelta(milliseconds=1500), timedelta(microseconds=1)])
def test_an_interval_with_a_part_below_a_second_is_duration_not_whole_seconds(every: timedelta) -> None:
    assert _codes_of(SchedulePattern.interval(every)) == {CheckProblemCode.DURATION_NOT_WHOLE_SECONDS}


def test_an_interval_below_one_second_in_whole_seconds_stays_value_out_of_bound() -> None:
    assert _codes_of(SchedulePattern.interval(timedelta(0))) == {CheckProblemCode.VALUE_OUT_OF_BOUND}


@pytest.mark.parametrize(
    ('every', 'words'),
    [(timedelta(0), 'must be at least 1 second, got 0 seconds'), (timedelta(seconds=-5), "'-PT5S' has a sign")],
)
def test_the_text_of_a_refused_interval_names_the_length_that_the_schedule_gives(every: timedelta, words: str) -> None:
    schedule = Schedule(
        's', target=_task, input=1, pattern=SchedulePattern.interval(every), timezone=ZoneInfo('UTC'), catch_up=1
    )
    checked = perennial.check(Definitions(tasks=(_task,), schedules=ScheduleSet('test', (schedule,))))
    assert isinstance(checked, Err), checked
    assert words in checked.error.problems[0].detail


def test_a_valid_pattern_passes() -> None:
    schedule = Schedule(
        's', target=_task, input=1, pattern=SchedulePattern.cron('0 9 * * 1-5'), timezone=ZoneInfo('UTC'), catch_up=1
    )
    assert isinstance(perennial.check(Definitions(tasks=(_task,), schedules=ScheduleSet('test', (schedule,)))), Ok)
