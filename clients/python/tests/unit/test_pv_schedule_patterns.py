# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The schedule patterns (what each one fires and what each one refuses, read with `SchedulePattern.fire_times`) and
the checks that `create` runs on a schedule: its catch-up, its target and its input."""

from __future__ import annotations

import io
import struct
from datetime import datetime, timedelta, timezone
from collections.abc import Callable
from typing import Any, Never
from zoneinfo import ZoneInfo

import pytest

import perennial
from tests.flow_support import Nums, ok_task, sum_task

UTC = ZoneInfo('UTC')
START = datetime(2026, 1, 1, tzinfo=timezone.utc)
END = datetime(2028, 3, 1, tzinfo=timezone.utc)
WEEKDAY = perennial.Weekday
URL = 'postgresql://user:pw@db.example/app'


def _fires(pattern: perennial.SchedulePattern, limit: int = 8) -> list[str]:
    result = pattern.fire_times(UTC, START, END, limit)
    assert isinstance(result, perennial.Ok), result
    return [fire.strftime('%Y-%m-%d %H:%M:%S') for fire in result.value]


def _refused(pattern: perennial.SchedulePattern) -> str:
    result = pattern.fire_times(UTC, START, END, 8)
    assert isinstance(result, perennial.Err) and isinstance(result.error, perennial.InvalidCall), result
    assert result.error.code is perennial.InvalidCallCode.TEXT_FORM_MALFORMED
    return result.error.detail


@pytest.mark.parametrize('limit', [-1, 0, 10_001, 2**32, 2**70])
def test_a_limit_out_of_its_range_is_refused_and_names_the_limit(limit: int) -> None:
    result = perennial.SchedulePattern.daily(hour=1, minute=0).fire_times(UTC, START, END, limit)
    assert isinstance(result, perennial.Err), result
    assert (result.error.code, result.error.field) == (perennial.InvalidCallCode.COUNT_OUT_OF_RANGE, 'limit'), result.error


def test_a_refusal_of_the_window_names_its_end_and_a_refusal_of_the_pattern_names_the_pattern() -> None:
    window = perennial.SchedulePattern.daily(hour=1, minute=0).fire_times(UTC, END, START, 8)
    pattern = perennial.SchedulePattern.cron('no cron').fire_times(UTC, START, END, 8)
    assert isinstance(window, perennial.Err) and isinstance(pattern, perennial.Err), (window, pattern)
    assert (window.error.field, pattern.error.field) == ('end', 'pattern')


def test_a_window_that_ends_before_it_starts_is_refused_with_its_own_code_and_not_a_duration_code() -> None:
    result = perennial.SchedulePattern.daily(hour=1, minute=0).fire_times(UTC, END, START, 8)
    assert isinstance(result, perennial.Err) and isinstance(result.error, perennial.InvalidCall), result
    assert result.error.code is perennial.InvalidCallCode.WINDOW_ENDS_BEFORE_START, result.error


def test_the_widest_window_of_utc_is_read_and_no_time_of_it_is_refused() -> None:
    first, last = datetime.min.replace(tzinfo=timezone.utc), datetime.max.replace(tzinfo=timezone.utc)
    hourly = perennial.SchedulePattern.hourly(minute=0)
    begin = hourly.fire_times(UTC, first, last, 2)
    end = hourly.fire_times(UTC, last.replace(hour=22), last, 8)
    assert isinstance(begin, perennial.Ok) and isinstance(end, perennial.Ok), (begin, end)
    assert [fire.isoformat() for fire in begin.value] == ['0001-01-01T00:00:00+00:00', '0001-01-01T01:00:00+00:00']
    assert [fire.isoformat() for fire in end.value] == ['9999-12-31T23:00:00+00:00']


@pytest.mark.parametrize(
    ('field', 'start', 'end'),
    [
        pytest.param('end', START, datetime.max.replace(tzinfo=ZoneInfo('America/New_York')), id='after-the-year-9999'),
        pytest.param('start', datetime.min.replace(tzinfo=ZoneInfo('Asia/Tokyo')), END, id='before-the-year-1'),
    ],
)
def test_a_time_outside_the_years_of_utc_is_refused_and_names_its_argument(field: str, start: datetime, end: datetime) -> None:
    result = perennial.SchedulePattern.daily(hour=1, minute=0).fire_times(UTC, start, end, 8)
    assert isinstance(result, perennial.Err), result
    assert (result.error.code, result.error.field) == (perennial.InvalidCallCode.DURATION_OUT_OF_RANGE, field), result.error


def test_a_cron_text_that_utf8_cannot_encode_is_a_malformed_pattern() -> None:
    result = perennial.SchedulePattern.cron('\ud800 * * * *').fire_times(UTC, START, END, 8)
    assert isinstance(result, perennial.Err), result
    assert (result.error.code, result.error.field) == (perennial.InvalidCallCode.TEXT_FORM_MALFORMED, 'pattern'), result.error


def test_a_time_zone_whose_name_utf8_cannot_encode_has_no_iana_name() -> None:
    header = struct.pack('>4sc15x6l', b'TZif', b'\0', 0, 0, 0, 0, 1, 4)
    zone = ZoneInfo.from_file(io.BytesIO(header + struct.pack('>lbb', 0, 0, 0) + b'UTC\0'), key='\ud800')
    result = perennial.SchedulePattern.daily(hour=1, minute=0).fire_times(zone, START, END, 8)
    assert isinstance(result, perennial.Err), result
    assert (result.error.code, result.error.field) == (perennial.InvalidCallCode.TIME_ZONE_MISSING, 'timezone'), result.error


def _core_refuses(monkeypatch: pytest.MonkeyPatch, text: str) -> None:
    """The core refuses each call of `fire_times` with `text`: the code, a bar and the detail."""

    def refuse(*_arguments: object) -> Never:
        raise ValueError(text)

    monkeypatch.setattr('perennial._core.schedule_fire_times', refuse)


@pytest.mark.parametrize(
    ('code', 'field'),
    [
        (perennial.InvalidCallCode.TEXT_FORM_MALFORMED, 'pattern'),
        (perennial.InvalidCallCode.TIME_ZONE_MISSING, 'timezone'),
        (perennial.InvalidCallCode.COUNT_OUT_OF_RANGE, 'limit'),
        (perennial.InvalidCallCode.WINDOW_ENDS_BEFORE_START, 'end'),
    ],
)
def test_a_refusal_of_the_core_names_what_it_is_for(
    monkeypatch: pytest.MonkeyPatch, code: perennial.InvalidCallCode, field: str
) -> None:
    _core_refuses(monkeypatch, f'{code.value}|the text of the core | with a bar')
    result = perennial.SchedulePattern.daily(hour=1, minute=0).fire_times(UTC, START, END, 8)
    assert isinstance(result, perennial.Err), result
    assert (result.error.code, result.error.field, result.error.detail) == (code, field, 'the text of the core | with a bar')


@pytest.mark.parametrize(
    'code',
    [
        'DURATION_OUT_OF_RANGE',
        'DURATION_OVER_MAXIMUM',
        'DURATION_NOT_WHOLE_MICROSECONDS',
        'TIME_BEFORE_MINIMUM',
        'TIME_NOT_WHOLE_MICROSECONDS',
        'TEXT_OF_ANOTHER_KIND',
        'TEXT_FROM_NEWER_FORMAT',
        pytest.param('NAME_INVALID', id='a-code-of-other-calls'),
        pytest.param('SOMETHING_NEW', id='no-code'),
    ],
)
def test_a_refusal_of_the_core_that_no_call_of_fire_times_gives_is_a_defect_that_names_its_code(
    monkeypatch: pytest.MonkeyPatch, code: str
) -> None:
    _core_refuses(monkeypatch, f'{code}|the text of the core')
    with pytest.raises(perennial.PerennialDefect, match=code):
        _ = perennial.SchedulePattern.daily(hour=1, minute=0).fire_times(UTC, START, END, 8)


# --- cron -----------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ('expression', 'phrase'),
    [
        pytest.param('0 24 * * *', "'hour' field: value 24 out of range 0-23", id='hour-24'),
        pytest.param('0 0 32 * *', "'day_of_month' field: value 32 out of range 1-31", id='day-of-month-32'),
        pytest.param('30-10 * * * *', 'range start 30 exceeds end 10', id='numeric-range-backwards'),
        pytest.param('0 0 * * FRI-MON', 'range start Friday comes after end', id='weekday-range-wraps'),
        pytest.param('0 0 * DEC-FEB *', 'range start December comes after end', id='month-range-wraps'),
        pytest.param('*/60 * * * *', 'step 60 exceeds the minute span 59', id='minute-step-60'),
        pytest.param('0 0 */31 * *', 'step 31 exceeds the day_of_month', id='day-of-month-step-31'),
        pytest.param('0 0 1 */12 *', 'step 12 exceeds the month span 11', id='month-step-12'),
        pytest.param('*/0 * * * *', 'step must be >= 1', id='step-0'),
        pytest.param('* * * *', 'expected 5 whitespace-separated cron fields, got 4', id='four-fields'),
        pytest.param('0 0 30 2 *', 'can never fire', id='february-30'),
        pytest.param('0 0 31 4 *', 'can never fire', id='april-31'),
    ],
)
def test_a_cron_expression_outside_the_domain_of_its_fields_is_refused_naming_the_field_and_the_reason(
    expression: str, phrase: str
) -> None:
    assert phrase in _refused(perennial.SchedulePattern.cron(expression))


def test_a_cron_step_at_the_span_of_its_field_is_accepted_and_fires_at_the_first_and_the_last_value() -> None:
    minute = _fires(perennial.SchedulePattern.cron('*/59 * * * *'), 4)
    day = _fires(perennial.SchedulePattern.cron('0 0 */30 * *'), 3)
    month = _fires(perennial.SchedulePattern.cron('0 0 1 */11 *'), 3)
    assert minute == ['2026-01-01 00:00:00', '2026-01-01 00:59:00', '2026-01-01 01:00:00', '2026-01-01 01:59:00']
    assert day == ['2026-01-01 00:00:00', '2026-01-31 00:00:00', '2026-02-01 00:00:00']
    assert month == ['2026-01-01 00:00:00', '2026-12-01 00:00:00', '2027-01-01 00:00:00']


def test_a_cron_schedule_for_the_29th_of_february_fires_in_a_leap_year_only() -> None:
    assert _fires(perennial.SchedulePattern.cron('0 0 29 2 *')) == ['2028-02-29 00:00:00']


def test_a_cron_schedule_with_a_day_of_month_that_february_lacks_and_a_weekday_fires_on_the_weekday_branch() -> None:
    fires = _fires(perennial.SchedulePattern.cron('0 0 30 2 FRI'), 4)
    assert fires == ['2026-02-06 00:00:00', '2026-02-13 00:00:00', '2026-02-20 00:00:00', '2026-02-27 00:00:00']


def test_a_cron_text_over_255_bytes_is_refused_naming_the_size() -> None:
    assert 'must be 1..=255 UTF-8 bytes, got 300' in _refused(perennial.SchedulePattern.cron('x' * 300))


# --- interval, hourly, daily, weekly, monthly -------------------------------------------------------------------------


@pytest.mark.parametrize(
    'every', [timedelta(0), timedelta(seconds=-1), timedelta(seconds=1, microseconds=500)], ids=['zero', 'negative', 'part-of-a-second']
)
def test_an_interval_of_zero_a_negative_interval_and_one_with_microseconds_are_refused(every: timedelta) -> None:
    assert 'IntervalSchedule' in _refused(perennial.SchedulePattern.interval(every))


@pytest.mark.parametrize('every', [timedelta(seconds=1), timedelta(days=365), timedelta(days=400)])
def test_an_interval_of_one_second_and_an_interval_above_a_year_are_accepted_with_no_maximum(
    every: timedelta,
) -> None:
    assert _fires(perennial.SchedulePattern.interval(every), 1) == ['2026-01-01 00:00:00']


def test_an_interval_fires_every_length_from_the_start() -> None:
    assert _fires(perennial.SchedulePattern.interval(timedelta(seconds=30)), 3) == [
        '2026-01-01 00:00:00',
        '2026-01-01 00:00:30',
        '2026-01-01 00:01:00',
    ]


def test_an_hourly_pattern_fires_at_its_minute_with_second_0_and_at_its_minute_and_second() -> None:
    assert _fires(perennial.SchedulePattern.hourly(minute=30), 2) == ['2026-01-01 00:30:00', '2026-01-01 01:30:00']
    assert _fires(perennial.SchedulePattern.hourly(minute=15, second=45), 2) == [
        '2026-01-01 00:15:45',
        '2026-01-01 01:15:45',
    ]


@pytest.mark.parametrize(
    ('make', 'phrase'),
    [
        pytest.param(lambda: perennial.SchedulePattern.hourly(minute=-1), 'expected u32', id='minute-below-0'),
        pytest.param(lambda: perennial.SchedulePattern.hourly(minute=60), 'minute must be between 0 and 59, got 60', id='minute-60'),
        pytest.param(lambda: perennial.SchedulePattern.hourly(minute=0, second=60), 'second must be between 0 and 59, got 60', id='second-60'),
        pytest.param(lambda: perennial.SchedulePattern.daily(hour=24, minute=0), 'out of range', id='hour-24'),
        pytest.param(
            lambda: perennial.SchedulePattern.weekly(days=frozenset(), hour=9, minute=0), 'at least one weekday', id='no-weekday'
        ),
        pytest.param(
            lambda: perennial.SchedulePattern.monthly(day=0, hour=3, minute=0), 'day_of_month must be between 1 and 31, got 0', id='day-0'
        ),
        pytest.param(
            lambda: perennial.SchedulePattern.monthly(day=32, hour=3, minute=0), 'day_of_month must be between 1 and 31, got 32', id='day-32'
        ),
    ],
)
def test_a_pattern_with_a_value_outside_its_range_is_refused_naming_the_value(make: Callable[[], perennial.SchedulePattern], phrase: str) -> None:
    assert phrase in _refused(make())


def test_a_daily_a_weekly_and_a_monthly_pattern_fire_at_their_times() -> None:
    daily = _fires(perennial.SchedulePattern.daily(hour=15, minute=30), 2)
    weekly = _fires(perennial.SchedulePattern.weekly(days=frozenset({WEEKDAY.MONDAY, WEEKDAY.FRIDAY}), hour=9, minute=0), 4)
    every_day = _fires(perennial.SchedulePattern.weekly(days=frozenset(WEEKDAY), hour=12, minute=0), 3)
    monthly = _fires(perennial.SchedulePattern.monthly(day=15, hour=3, minute=0), 3)
    assert daily == ['2026-01-01 15:30:00', '2026-01-02 15:30:00']
    assert weekly == ['2026-01-02 09:00:00', '2026-01-05 09:00:00', '2026-01-09 09:00:00', '2026-01-12 09:00:00']
    assert every_day == ['2026-01-01 12:00:00', '2026-01-02 12:00:00', '2026-01-03 12:00:00']
    assert monthly == ['2026-01-15 03:00:00', '2026-02-15 03:00:00', '2026-03-15 03:00:00']


def test_a_monthly_pattern_for_day_31_skips_the_months_that_have_30_days_or_less() -> None:
    fires = _fires(perennial.SchedulePattern.monthly(day=31, hour=0, minute=0), 5)
    assert fires == ['2026-01-31 00:00:00', '2026-03-31 00:00:00', '2026-05-31 00:00:00', '2026-07-31 00:00:00', '2026-08-31 00:00:00']


def test_the_weekday_enum_has_the_seven_days_from_monday_to_sunday() -> None:
    assert [day.value for day in WEEKDAY] == ['MONDAY', 'TUESDAY', 'WEDNESDAY', 'THURSDAY', 'FRIDAY', 'SATURDAY', 'SUNDAY']


# --- the checks of a schedule at create -------------------------------------------------------------------------------

EVERY_MINUTE = perennial.SchedulePattern.interval(timedelta(minutes=1))


def _schedule(name: str, target: perennial.Task[Any, Any, Any], value: object, *, catch_up: int = 1, pattern: perennial.SchedulePattern = EVERY_MINUTE) -> perennial.Schedule:  # SAFETY: the cases give a schedule input of any type: the check refuses one that does not fit the target
    return perennial.Schedule(name, target, value, pattern=pattern, timezone=UTC, catch_up=catch_up)


def _create(*schedules: perennial.Schedule) -> perennial.Ok[perennial.AsyncPerennial] | perennial.Err[perennial.InvalidConfig]:
    definitions = perennial.Definitions(tasks=(ok_task, sum_task), schedules=perennial.ScheduleSet('test', tuple(schedules)))
    return perennial.AsyncPerennial.create(definitions, database=perennial.Database(url=URL))


def _problems(created: perennial.Ok[perennial.AsyncPerennial] | perennial.Err[perennial.InvalidConfig] | perennial.Ok[perennial.CheckPassed] | perennial.Err[perennial.InvalidConfig]) -> list[tuple[perennial.CheckProblemCode, str, str]]:
    assert isinstance(created, perennial.Err) and isinstance(created.error, perennial.InvalidConfig), created
    return [(p.code, p.subject.text, p.detail) for p in created.error.problems]


def test_a_schedule_of_a_registered_task_with_a_good_input_is_accepted() -> None:
    assert isinstance(_create(_schedule('pv_ok', sum_task, Nums(values=(1, 2)))), perennial.Ok)


@pytest.mark.parametrize('catch_up', [0, -1])
def test_a_catch_up_below_one_is_refused_naming_the_schedule_and_the_bound(catch_up: int) -> None:
    (problem,) = _problems(_create(_schedule('pv_catch_up', sum_task, Nums(values=(1,)), catch_up=catch_up)))
    assert problem == (
        perennial.CheckProblemCode.VALUE_OUT_OF_BOUND,
        'schedule pv_catch_up',
        f'`catch_up` is {catch_up}; the bound is 1..=2147483647',
    )


def test_a_schedule_of_a_task_that_the_definitions_do_not_list_is_refused_naming_the_task() -> None:
    definitions = perennial.Definitions(tasks=(ok_task,), schedules=perennial.ScheduleSet('test', (_schedule('pv_unlisted', sum_task, Nums(values=(1,))),)))
    created = perennial.AsyncPerennial.create(definitions, database=perennial.Database(url=URL))
    (problem,) = _problems(created)
    assert problem[0] is perennial.CheckProblemCode.DEFINITION_REFERENCED_NOT_LISTED
    assert problem[1] == 'schedule pv_unlisted' and 'task `flow_sum` is named and is not in the definitions' in problem[2]


def test_a_schedule_input_of_the_wrong_type_is_refused_as_an_input_that_does_not_fit_naming_the_types() -> None:
    (problem,) = _problems(_create(_schedule('pv_wrong_type', sum_task, 'not an object')))
    assert problem[0] is perennial.CheckProblemCode.SCHEDULE_INPUT_DOES_NOT_FIT
    assert problem[1] == 'schedule pv_wrong_type'
    assert "does not fit target 'flow_sum'" in problem[2] and 'expected' in problem[2]


def _text_target() -> perennial.Task[Any, Any, Any]:
    @perennial.task(
        'pv_any_input',
        execution=perennial.Execution.SHARED,
        timeout=5 * timedelta(seconds=1),
        cancel_grace=timedelta(seconds=1),
        retry=perennial.Retry.none(),
        retention=perennial.Retention.days(7),
    )
    async def any_input(attempt: perennial.AsyncAttempt, value: Any) -> perennial.TaskResult[int]:  # SAFETY: the task declares its input as `Any` on purpose: the test pins that a schedule input of any shape that JSON can hold reaches such a task
        _ = attempt
        return perennial.Ok(1)

    return any_input


def _self_holding() -> dict[str, Any]:  # SAFETY: a dict that holds itself: the test builds a loop on purpose
    looped: dict[str, Any] = {}  # SAFETY: a dict that holds itself: the test builds a loop on purpose
    looped['itself'] = looped
    return looped


def _nested(levels: int) -> list[object]:  # SAFETY: a list nested to the given depth: the members are lists, to any depth
    value: list[object] = []
    for _ in range(levels - 1):
        value = [value]
    return value


@pytest.mark.parametrize(
    ('value', 'phrase'),
    [
        pytest.param('\ud800', 'lone UTF-16 surrogate', id='lone-surrogate'),
        pytest.param(_self_holding(), 'value nesting depth exceeds 200', id='holds-itself'),
        pytest.param(_nested(400), 'value nesting depth exceeds 200', id='400-levels'),
    ],
)
def test_a_schedule_input_that_json_cannot_hold_is_refused_at_create_naming_the_target_and_the_cause(
    value: object, phrase: str  # SAFETY: the parametrized cases give a schedule input of any type: a text, and dicts and lists that JSON cannot hold
) -> None:
    created = perennial.AsyncPerennial.create(
        perennial.Definitions(tasks=(_text_target(),), schedules=perennial.ScheduleSet('test', (_schedule('pv_bad_input', _text_target(), value),))),
        database=perennial.Database(url=URL),
    )
    (problem,) = _problems(created)
    assert problem[0] is perennial.CheckProblemCode.SCHEDULE_INPUT_DOES_NOT_FIT and problem[1] == 'schedule pv_bad_input'
    assert phrase in problem[2], problem


def test_two_bad_schedules_give_one_problem_each_in_the_order_of_the_schedules() -> None:
    target = _text_target()
    schedules = (
        _schedule('pv_first', target, '\ud800'),
        _schedule('pv_second', target, _self_holding()),
        _schedule('pv_third', target, 5),
    )
    created = perennial.AsyncPerennial.create(
        perennial.Definitions(tasks=(target,), schedules=perennial.ScheduleSet('test', schedules)), database=perennial.Database(url=URL)
    )
    assert [subject for _, subject, _ in _problems(created)] == ['schedule pv_first', 'schedule pv_second']


def test_a_schedule_that_names_a_name_twice_is_refused() -> None:
    created = _create(_schedule('pv_twice', sum_task, Nums(values=(1,))), _schedule('pv_twice', sum_task, Nums(values=(2,))))
    assert _problems(created) == [
        (perennial.CheckProblemCode.SCHEDULE_NAME_REPEATED, 'schedules', '`pv_twice` is declared more than once')
    ]


def test_a_schedule_with_a_cron_pattern_outside_its_domain_is_refused_at_create_and_create_does_not_raise() -> None:
    bad = _schedule('pv_bad_cron', sum_task, Nums(values=(1,)), pattern=perennial.SchedulePattern.cron('0 24 * * *'))
    created = _create(bad)
    assert isinstance(created, perennial.Err) and isinstance(created.error, perennial.InvalidConfig), created


# --- a target that the definitions do not list, and a pattern that cannot be read, are problems and never raise ------


@perennial.task(
    'pv_no_retention',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=5),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
)
async def _no_retention_task(attempt: perennial.AsyncAttempt, value: Nums) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(sum(value.values))


def _unlisted_target_definitions() -> perennial.Definitions:
    return perennial.Definitions(
        tasks=(ok_task,), schedules=perennial.ScheduleSet('test', (_schedule('pv_unlisted_no_retention', _no_retention_task, Nums(values=(1,))),))
    )


def test_a_schedule_of_an_unlisted_task_without_retention_is_refused_by_check_as_a_problem() -> None:
    checked = perennial.check(_unlisted_target_definitions())
    (problem,) = _problems(checked)
    assert problem[0] is perennial.CheckProblemCode.DEFINITION_REFERENCED_NOT_LISTED
    assert problem[1] == 'schedule pv_unlisted_no_retention'
    assert 'task `pv_no_retention` is named and is not in the definitions' in problem[2]


def test_a_schedule_of_an_unlisted_task_without_retention_is_refused_by_create_as_a_problem() -> None:
    created = perennial.AsyncPerennial.create(_unlisted_target_definitions(), database=perennial.Database(url=URL))
    (problem,) = _problems(created)
    assert problem[0] is perennial.CheckProblemCode.DEFINITION_REFERENCED_NOT_LISTED


UNREADABLE_PATTERNS = [
    pytest.param(perennial.SchedulePattern.cron('bad'), 'CRON_EXPRESSION_MALFORMED', id='cron-fields'),
    pytest.param(
        perennial.SchedulePattern.daily(hour=24, minute=0), 'VALUE_OUT_OF_BOUND', id='daily-hour-24'
    ),
    pytest.param(
        perennial.SchedulePattern.interval(timedelta(milliseconds=500)),
        'DURATION_NOT_WHOLE_SECONDS',
        id='interval-half-second',
    ),
    pytest.param(
        perennial.SchedulePattern.interval(timedelta(seconds=1, milliseconds=500)),
        'DURATION_NOT_WHOLE_SECONDS',
        id='interval-one-and-a-half-seconds',
    ),
    pytest.param(
        perennial.SchedulePattern.weekly(days=frozenset(), hour=1, minute=0),
        'VALUE_OUT_OF_BOUND',
        id='weekly-no-day',
    ),
]

@pytest.mark.parametrize(('pattern', 'code'), UNREADABLE_PATTERNS)
def test_check_names_a_pattern_that_cannot_be_read_with_the_code_of_its_cause_and_does_not_raise(
    pattern: perennial.SchedulePattern, code: str
) -> None:
    definitions = perennial.Definitions(tasks=(ok_task, sum_task), schedules=perennial.ScheduleSet('test', (_schedule('pv_bad_pattern', sum_task, Nums(values=(1,)), pattern=pattern),)))
    (problem,) = _problems(perennial.check(definitions))
    assert (problem[0].value, problem[1]) == (code, 'schedule pv_bad_pattern')


@pytest.mark.parametrize(('pattern', 'code'), UNREADABLE_PATTERNS)
def test_create_names_a_pattern_that_cannot_be_read_with_the_code_of_its_cause_and_does_not_raise(
    pattern: perennial.SchedulePattern, code: str
) -> None:
    (problem,) = _problems(_create(_schedule('pv_bad_pattern', sum_task, Nums(values=(1,)), pattern=pattern)))
    assert (problem[0].value, problem[1]) == (code, 'schedule pv_bad_pattern')


@pytest.mark.parametrize('declared', [perennial.check, _create])
def test_a_malformed_pattern_and_another_problem_of_the_schedule_are_both_reported(declared: Callable[[perennial.Definitions], object]) -> None:
    schedule = perennial.Schedule(
        'pv_pattern_and_target',
        target=_no_retention_task,
        input=Nums(values=(1,)),
        pattern=perennial.SchedulePattern.cron('bad'),
        timezone=UTC,
        catch_up=1,
    )
    definitions = perennial.Definitions(tasks=(ok_task,), schedules=perennial.ScheduleSet('test', (schedule,)))
    created = (
        perennial.check(definitions)
        if declared is perennial.check
        else perennial.AsyncPerennial.create(definitions, database=perennial.Database(url=URL))
    )
    codes = [code for code, _, _ in _problems(created)]
    assert perennial.CheckProblemCode.CRON_EXPRESSION_MALFORMED in codes
    assert perennial.CheckProblemCode.DEFINITION_REFERENCED_NOT_LISTED in codes
