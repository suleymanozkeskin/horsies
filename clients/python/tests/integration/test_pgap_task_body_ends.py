# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""What a task body can hand back that the codec refuses, and the ends of a body that raises or whose stored input
does not read: the end names its code and its cause, the stored text holds no part of the refused value, and the next
run of the same worker (the same test runtime) goes on."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import psycopg
import pydantic
import pytest

import horsies

import horsies.sets
from tests.flow_support import Num, open_runtime, run_idle
from tests.outcome_support import SystemFailureText, system_failure_text
from tests.ss_support import uuid_of
from tests.task_support import WEEK, shared_task


class AnyDataError(horsies.Error, code='PGAP_ANY_DATA'):
    data: Any


type _Nested = list[_Nested]


def _deep(levels: int) -> _Nested:
    value: _Nested = []
    for _ in range(levels - 1):
        value = [value]
    return value


def _dict_that_holds_itself() -> dict[str, Any]:  # SAFETY: a dict that holds itself: the test builds a loop on purpose
    looped: dict[str, Any] = {}  # SAFETY: a dict that holds itself: the test builds a loop on purpose
    looped['self'] = looped
    return looped


class Strict(pydantic.BaseModel):
    count: int

    @pydantic.field_validator('count')
    @classmethod
    def _count_is_small(cls, value: int) -> int:
        if value > 10:
            raise ValueError(f'the count {value} is too large')
        return value


@dataclass(frozen=True)
class Text:
    text: str


@dataclass(frozen=True)
class Nothing:
    """An input with no field."""


@shared_task('pgap_data_error', retention=WEEK)
async def _data_error(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int, AnyDataError]:
    _ = attempt
    match value.n:
        case 1:
            return horsies.Err(AnyDataError(data=_dict_that_holds_itself()))
        case 2:
            return horsies.Err(AnyDataError(data=_deep(302)))
        case 3:
            return horsies.Err(AnyDataError(data=b'\xff\xfe'))
        case 4:
            return horsies.Err(AnyDataError(data={frozenset({1}): 'key without a JSON form'}))
        case 5:
            return horsies.Err(AnyDataError(data='\ud800'))
        case 6:
            return horsies.Err(AnyDataError(data={'\ud800': 1}))
        case _:
            return horsies.Ok(value.n)


@shared_task('pgap_value_result', retention=WEEK)
async def _value_result(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[Any, AnyDataError]:
    _ = attempt
    match value.n:
        case 1:
            return horsies.Ok({'\ud800': 1})
        case 2:
            return horsies.Ok(_dict_that_holds_itself())
        case 3:
            return horsies.Ok(_deep(302))
        case 4:
            return horsies.Ok({frozenset({1}): 2})
        case 6:
            return horsies.Ok(_deep(201))
        case 5:
            return horsies.Ok(Text(text='\ud800'))
        case _:
            return horsies.Ok(value.n)


@shared_task('pgap_raises', retention=WEEK)
async def _raises(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int, AnyDataError]:
    _ = attempt
    match value.n:
        case 1:
            raise ValueError('text with a lone surrogate \ud800 inside')
        case 2:
            Strict(count=11)
            return horsies.Ok(0)
        case 3:
            Strict.model_validate({'count': 'secret-marker-77'})
            return horsies.Ok(0)
        case _:
            return horsies.Ok(value.n)


@shared_task('pgap_strict_input', retention=WEEK)
async def _strict_input(attempt: horsies.AsyncAttempt, value: Strict) -> horsies.TaskResult[int, AnyDataError]:
    _ = attempt
    return horsies.Ok(value.count)


@shared_task('pgap_no_input', retention=WEEK)
async def _no_input(attempt: horsies.AsyncAttempt, value: Nothing) -> horsies.TaskResult[int, AnyDataError]:
    _ = (attempt, value)
    return horsies.Ok(42)


@shared_task('pgap_num_echo', retention=WEEK)
async def _num_echo(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int, AnyDataError]:
    _ = attempt
    return horsies.Ok(value.n)


DEFINITIONS = horsies.Definitions(
    tasks=(_data_error, _value_result, _raises, _strict_input, _no_input, _num_echo)
)


async def _end_of[In, T, E: horsies.Error](
    runtime: horsies.TestRuntime, task: horsies.Task[In, T, E], value: In
) -> horsies.sets.TaskWaitOutcome[T, E]:
    sent = await runtime.app.send(task, value)
    assert isinstance(sent, horsies.Sent), sent
    await run_idle(runtime)
    return await runtime.app.wait(sent.run, max_wait=timedelta(seconds=10))


async def _end_then_a_later_run_completes[In, T, E: horsies.Error](
    runtime: horsies.TestRuntime, task: horsies.Task[In, T, E], value: In
) -> SystemFailureText:
    failure = system_failure_text(await _end_of(runtime, task, value))
    later = await _end_of(runtime, _num_echo, Num(n=9))
    assert later == horsies.Completed(9), 'the worker goes on after the refused value'
    return failure


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('which', 'phrase'),
    [
        pytest.param(1, 'nesting', id='data-that-holds-itself'),
        pytest.param(2, 'nesting depth exceeds 200', id='data-nested-too-deep'),
        pytest.param(4, 'key', id='data-with-a-key-that-has-no-json-form'),
        pytest.param(5, 'lone UTF-16 surrogate', id='data-with-a-lone-surrogate'),
        pytest.param(6, 'lone UTF-16 surrogate', id='data-with-a-lone-surrogate-key'),
    ],
)
async def test_a_declared_error_whose_data_the_codec_refuses_ends_the_task_with_the_code_of_its_fault_naming_the_cause_and_the_worker_goes_on(
    db_url: str, which: int, phrase: str
) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        failure = await _end_then_a_later_run_completes(runtime, _data_error, Num(n=which))
    # A key of another type is a mismatch; the other faults are of values of the right type.
    of_the_type = phrase != 'key'
    assert failure.code is (
        horsies.BuiltInCode.RETURN_VALUE_NOT_STORABLE if of_the_type else horsies.BuiltInCode.RETURN_TYPE_MISMATCH
    )
    assert failure.detail.startswith('the data of the declared error cannot be encoded: '), failure.detail
    assert phrase in failure.detail, failure.detail


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('which', 'phrase'),
    [
        pytest.param(1, 'lone UTF-16 surrogate', id='dict-key-with-a-lone-surrogate'),
        pytest.param(2, 'nesting', id='dict-that-holds-itself'),
        pytest.param(3, 'nesting depth exceeds 200', id='value-nested-too-deep'),
        pytest.param(4, 'key', id='dict-key-without-a-json-form'),
        pytest.param(5, 'lone UTF-16 surrogate', id='model-value-that-holds-a-lone-surrogate'),
    ],
)
async def test_a_value_that_the_codec_refuses_ends_the_task_with_the_code_of_its_fault_naming_the_cause_and_the_worker_goes_on(
    db_url: str, which: int, phrase: str
) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        failure = await _end_then_a_later_run_completes(runtime, _value_result, Num(n=which))
    # A key of another type is a mismatch; the other faults are of values of the right type.
    of_the_type = phrase != 'key'
    assert failure.code is (
        horsies.BuiltInCode.RETURN_VALUE_NOT_STORABLE if of_the_type else horsies.BuiltInCode.RETURN_TYPE_MISMATCH
    )
    assert failure.detail.startswith('the return value cannot be encoded: '), failure.detail
    assert phrase in failure.detail, failure.detail


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_exception_whose_text_holds_a_lone_surrogate_ends_the_task_as_unhandled_exception_and_the_worker_goes_on(
    db_url: str,
) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        failure = await _end_then_a_later_run_completes(runtime, _raises, Num(n=1))
    assert failure.code is horsies.BuiltInCode.UNHANDLED_EXCEPTION
    # the lone surrogate cannot cross as UTF-8: the bridge carries the text with the bad code point escaped
    assert failure.detail == 'ValueError: text with a lone surrogate \\ud800 inside', failure.detail


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_validator_error_raised_in_a_body_ends_the_task_as_unhandled_exception_naming_the_validator_text(
    db_url: str,
) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        failure = await _end_then_a_later_run_completes(runtime, _raises, Num(n=2))
    assert failure.code is horsies.BuiltInCode.UNHANDLED_EXCEPTION
    assert failure.detail.startswith('ValidationError: '), failure.detail
    assert 'the count 11 is too large' in failure.detail, failure.detail


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_validation_error_raised_in_a_body_stores_no_part_of_the_value_that_the_validator_refused(
    db_url: str,
) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        failure = system_failure_text(await _end_of(runtime, _raises, Num(n=3)))
    assert failure.code is horsies.BuiltInCode.UNHANDLED_EXCEPTION
    assert 'secret-marker-77' not in failure.detail, failure.detail
    assert 'count' in failure.detail, failure.detail


async def _end_with_stored_input[In, T, E: horsies.Error](
    db_url: str, task: horsies.Task[In, T, E], sent_value: In, stored_json: str
) -> horsies.sets.TaskWaitOutcome[T, E]:
    runtime = await open_runtime(horsies.Definitions(tasks=(task,)), db_url)
    async with runtime:
        assert isinstance(await runtime.app.queues.pause('default', reason='hold'), horsies.Applied)
        sent = await runtime.app.send(task, sent_value)
        assert isinstance(sent, horsies.Sent), sent
        async with await psycopg.AsyncConnection.connect(db_url, autocommit=True) as conn:
            await conn.execute(
                'UPDATE horsies.horsies_task_runs SET input = %s WHERE id = %s',
                (b'\x00' + stored_json.encode(), uuid_of(sent.run)),
            )
        assert isinstance(await runtime.app.queues.resume('default', reason='go'), horsies.Applied)
        await run_idle(runtime)
        return await runtime.app.wait(sent.run, max_wait=timedelta(seconds=5))


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('stored_json', 'phrase'),
    [
        pytest.param('{"count":"\\ud800"}', 'lone surrogate', id='lone-surrogate-escape'),
        pytest.param('{"count":1e9999}', 'binary64', id='number-outside-binary64'),
        pytest.param('{"count":' + '[' * 301 + ']' * 301 + '}', 'nested deeper than 300 levels', id='nested-past-the-bound'),
    ],
)
async def test_a_stored_input_that_is_no_valid_json_ends_the_run_as_stored_input_unreadable_and_the_body_does_not_run(
    db_url: str, stored_json: str, phrase: str
) -> None:
    ended = await _end_with_stored_input(db_url, _strict_input, Strict(count=1), stored_json)
    failure = system_failure_text(ended)
    assert failure.code is horsies.BuiltInCode.STORED_INPUT_UNREADABLE, failure
    assert failure.detail.startswith('stored input refused: '), failure.detail
    assert phrase in failure.detail, failure.detail


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_validator_text_with_a_lone_surrogate_ends_the_run_as_stored_input_unreadable_and_the_worker_goes_on(
    db_url: str,
) -> None:
    ended = await _end_with_stored_input(db_url, _strict_input, Strict(count=1), '{"count":11}')
    failure = system_failure_text(ended)
    assert failure.code is horsies.BuiltInCode.STORED_INPUT_UNREADABLE, failure


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_stored_input_of_an_empty_object_runs_a_task_whose_input_has_no_field(db_url: str) -> None:
    ended = await _end_with_stored_input(db_url, _no_input, Nothing(), '{}')
    assert ended == horsies.Completed(42)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_declared_error_whose_data_holds_bytes_stores_them_as_base64_text_and_not_the_raw_bytes(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        ended = await _end_of(runtime, _data_error, Num(n=3))
    assert ended == AnyDataError(data='//4='), ended


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_result_nested_201_levels_is_refused_as_an_input_of_that_depth_is(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        ended = await _end_of(runtime, _value_result, Num(n=6))
    assert isinstance(ended, horsies.NotCompleted), ended
