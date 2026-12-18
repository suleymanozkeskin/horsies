"""A schedule input that does not fit its target is refused at `create` and `check` with
`SCHEDULE_INPUT_DOES_NOT_FIT`, and is never compiled into a made-up input."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, cast
from zoneinfo import ZoneInfo

import horsies
from horsies.core.compile import compile_check_inputs

_QUEUE = horsies.Queue('si_q', priority=1)
_DATABASE = horsies.Database(url='postgresql://postgres@127.0.0.1:1/never_connected')


@horsies.task(
    'si_task',
    execution=horsies.Execution.SHARED,
    queue=_QUEUE,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def _task(attempt: horsies.AsyncAttempt, number: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(number)


# SAFETY: the cases pass inputs of every type, including ones that do not fit the target; the schedule must refuse them
def _definitions(schedule_input: object) -> horsies.Definitions:
    schedule = horsies.Schedule(
        'si_nightly',
        target=_task,
        # SAFETY: the input is deliberately not the input type of the target: the test pins how create and check refuse it
        input=cast('Any', schedule_input),
        pattern=horsies.SchedulePattern.daily(hour=3, minute=0),
        timezone=ZoneInfo('UTC'),
        catch_up=1,
    )
    return horsies.Definitions(tasks=(_task,), schedules=(schedule,))


# SAFETY: the error of `create` or `check` is a union of refusals; the helper asserts that it is `InvalidConfig`
def _codes(error: object) -> list[str]:
    assert isinstance(error, horsies.InvalidConfig), error
    return [problem.code.value for problem in error.problems]


# SAFETY: a compiled code schedule is a bridge dict: a JSON object with values of different types
def _code_schedules(definitions: horsies.Definitions) -> list[dict[str, Any]]:
    # SAFETY: `compile_check_inputs` returns a bridge dict whose `definitions` entry is the dict of the app definitions
    app_definitions = cast('dict[str, Any]', compile_check_inputs(definitions)['definitions'])
    # SAFETY: the `code_schedules` entry of the app definitions is the list of compiled schedule dicts
    return cast('list[dict[str, Any]]', app_definitions['code_schedules'])


def test_an_input_that_cannot_be_encoded_is_refused_at_create_and_check() -> None:
    definitions = _definitions(object())
    created = horsies.Horsies.create(definitions, database=_DATABASE)
    checked = horsies.check(definitions)
    assert isinstance(created, horsies.Err) and isinstance(checked, horsies.Err)
    assert _codes(created.error) == ['SCHEDULE_INPUT_DOES_NOT_FIT']
    assert _codes(checked.error) == ['SCHEDULE_INPUT_DOES_NOT_FIT']


def test_an_input_that_cannot_be_encoded_is_not_compiled_into_a_null_input() -> None:
    assert _code_schedules(_definitions(object())) == []


def test_an_input_of_the_wrong_type_is_refused_at_create() -> None:
    created = horsies.Horsies.create(_definitions('not an int'), database=_DATABASE)
    assert isinstance(created, horsies.Err)
    assert _codes(created.error) == ['SCHEDULE_INPUT_DOES_NOT_FIT']


def test_an_input_that_fits_is_compiled_with_its_bytes() -> None:
    schedules = _code_schedules(_definitions(7))
    assert [s['name'] for s in schedules] == ['si_nightly']
    assert schedules[0]['input'] == b'7'
    assert isinstance(horsies.check(_definitions(7)), horsies.Ok)
