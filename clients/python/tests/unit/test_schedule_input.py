"""A schedule input that does not fit its target is refused at `create` and `check` with
`SCHEDULE_INPUT_DOES_NOT_FIT`, and is never compiled into a made-up input."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Any, cast
from zoneinfo import ZoneInfo

import horsies
from horsies.core.compile import compile_check_inputs

_QUEUE = horsies.Queue('si_q', priority=1)
_DATABASE = horsies.Database(url='postgresql://postgres@127.0.0.1:1/never_connected')


@dataclass(frozen=True)
class _OtherIn:
    other: str


@dataclass(frozen=True)
class _FloatKeyIn:
    tenant: float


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


def _other_of(inp: _OtherIn) -> str:
    return inp.other


def _float_tenant_of(inp: _FloatKeyIn) -> str | int:
    # SAFETY: the test pins that a non-canonical float key value is refused; the value stays a float at runtime
    return cast('str | int', inp.tenant)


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
    return horsies.Definitions(tasks=(_task,), schedules=horsies.ScheduleSet('test', (schedule,)))


# SAFETY: the error of `create` or `check` is a union of refusals; the helper asserts that it is `InvalidConfig`
def _codes(error: object) -> list[str]:
    assert isinstance(error, horsies.InvalidConfig), error
    return [problem.code.value for problem in error.problems]


# SAFETY: a compiled code schedule is a bridge dict: a JSON object with values of different types
def _code_schedules(definitions: horsies.Definitions) -> list[dict[str, Any]]:
    # SAFETY: `compile_check_inputs` returns a bridge dict whose `definitions` entry is the dict of the app definitions
    app_definitions = cast('dict[str, Any]', compile_check_inputs(definitions)['definitions'])
    # SAFETY: the `schedule_set` entry of the app definitions holds the list of compiled schedule dicts
    return cast('list[dict[str, Any]]', app_definitions['schedule_set']['schedules'])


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


def test_schedule_without_limit_key_field_is_refused_at_check_and_create() -> None:
    lim = horsies.RunLimit('si_lim', initial_max_open=2, when_full=horsies.WhenFull.WAIT)

    @horsies.task(
        'si_keyed_task',
        execution=horsies.Execution.SHARED,
        queue=_QUEUE,
        cancel_grace=timedelta(seconds=1),
        timeout=timedelta(seconds=10),
        retry=horsies.Retry.none(),
        retention=horsies.Retention.days(7),
        run_limit=lim.per_key(_other_of, field='tenant'),
    )
    async def _keyed_task(attempt: horsies.AsyncAttempt, data: _OtherIn) -> horsies.TaskResult[int]:
        _ = (attempt, data)
        return horsies.Ok(1)

    schedule = horsies.Schedule(
        'si_missing_key',
        target=_keyed_task,
        input=_OtherIn(other='acme'),
        pattern=horsies.SchedulePattern.daily(hour=3, minute=0),
        timezone=ZoneInfo('UTC'),
        catch_up=1,
    )
    definitions = horsies.Definitions(tasks=(_keyed_task,), schedules=horsies.ScheduleSet('test', (schedule,)))
    checked = horsies.check(definitions)
    assert isinstance(checked, horsies.Err), checked
    assert any(p.code.value == 'SCHEDULE_LIMIT_KEY_INVALID' for p in checked.error.problems), checked.error.problems


def test_schedule_with_non_canonical_limit_key_value_is_refused_at_check() -> None:
    lim = horsies.RunLimit('si_lim_float', initial_max_open=2, when_full=horsies.WhenFull.WAIT)

    @horsies.task(
        'si_float_keyed_task',
        execution=horsies.Execution.SHARED,
        queue=_QUEUE,
        cancel_grace=timedelta(seconds=1),
        timeout=timedelta(seconds=10),
        retry=horsies.Retry.none(),
        retention=horsies.Retention.days(7),
        run_limit=lim.per_key(_float_tenant_of, field='tenant'),
    )
    async def _float_keyed_task(attempt: horsies.AsyncAttempt, data: _FloatKeyIn) -> horsies.TaskResult[int]:
        _ = (attempt, data)
        return horsies.Ok(1)

    schedule = horsies.Schedule(
        'si_bad_key',
        target=_float_keyed_task,
        input=_FloatKeyIn(tenant=1.5),
        pattern=horsies.SchedulePattern.daily(hour=3, minute=0),
        timezone=ZoneInfo('UTC'),
        catch_up=1,
    )
    definitions = horsies.Definitions(tasks=(_float_keyed_task,), schedules=horsies.ScheduleSet('test', (schedule,)))
    checked = horsies.check(definitions)
    assert isinstance(checked, horsies.Err), checked
    assert any(p.code.value == 'SCHEDULE_LIMIT_KEY_INVALID' for p in checked.error.problems), checked.error.problems
