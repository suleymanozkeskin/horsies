# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The typed wire form of a task input and result on the test runtime: what is written for each supported type, what a
stored form reads as, what a stored value that does not fit its type does, and the data of a declared error."""

from __future__ import annotations

import dataclasses
import decimal
import enum
import json
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

import psycopg
import pytest

import perennial

import perennial.sets
from tests.flow_support import Num, open_runtime, run_idle
from tests.outcome_support import system_failure_text
from tests.ss_support import uuid_of
from tests.task_support import WEEK, TaskCall, shared_task, task_call


class Color(enum.Enum):
    RED = 'red'


@dataclasses.dataclass(frozen=True)
class Everything:
    whole: int
    ratio: float
    price: decimal.Decimal
    when: datetime
    ident: uuid.UUID
    color: Color
    pair: tuple[int, ...]
    big: int


class OddData(perennial.Error, code='PV_ODD_DATA'):
    data: Any


@dataclasses.dataclass(frozen=True)
class Plain:
    x: int


@shared_task('pv_echo_everything', retention=WEEK)
async def _echo_everything(attempt: perennial.AsyncAttempt, value: Everything) -> perennial.TaskResult[Everything]:
    _ = attempt
    return perennial.Ok(value)


@shared_task('pv_echo_int', retention=WEEK)
async def _echo_int(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value)


@shared_task('pv_echo_bool', retention=WEEK)
async def _echo_bool(attempt: perennial.AsyncAttempt, value: bool) -> perennial.TaskResult[bool]:
    _ = attempt
    return perennial.Ok(value)


@shared_task('pv_echo_when', retention=WEEK)
async def _echo_when(attempt: perennial.AsyncAttempt, value: datetime) -> perennial.TaskResult[datetime]:
    _ = attempt
    return perennial.Ok(value)


@shared_task('pv_echo_float', retention=WEEK)
async def _echo_float(attempt: perennial.AsyncAttempt, value: float) -> perennial.TaskResult[float]:
    _ = attempt
    return perennial.Ok(value)


@shared_task('pv_fail_with_data', retention=WEEK)
async def _fail_with_data(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, OddData]:
    _ = attempt
    looped: list[Any] = []
    looped.append(looped)
    cases: list[Any] = [
        (1, 2),
        {1, 2},
        decimal.Decimal('1.5'),
        datetime(2030, 1, 1, tzinfo=timezone.utc),
        uuid.UUID(int=1),
        Color.RED,
        Plain(x=1),
        object(),
        float('nan'),
        float('inf'),
        10**5000,
        looped,
        {'secret-marker': object()},
    ]
    return perennial.Err(OddData(data=cases[value.n]))


DEFINITIONS = perennial.Definitions(
    tasks=(_echo_everything, _echo_int, _echo_bool, _echo_when, _echo_float, _fail_with_data)
)
WHEN = datetime(2030, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
EVERYTHING = Everything(
    whole=1,
    ratio=1.0,
    price=decimal.Decimal('1.50'),
    when=WHEN,
    ident=uuid.UUID('12345678-1234-5678-1234-567812345678'),
    color=Color.RED,
    pair=(1, 2),
    big=2**70,
)


async def _open(db_url: str) -> perennial.TestRuntime:
    return await open_runtime(DEFINITIONS, db_url)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_each_supported_type_is_written_in_its_wire_form_and_reads_back_as_its_type(db_url: str) -> None:
    runtime = await _open(db_url)
    async with runtime:
        sent = await runtime.app.send(_echo_everything, EVERYTHING)
        assert isinstance(sent, perennial.Sent), sent
        stored = await runtime.app.input(perennial.TaskRunRef.of_id(sent.run.id))
        await run_idle(runtime)
        ended = await runtime.app.wait(sent.run, max_wait=timedelta(seconds=5))
    assert isinstance(stored, perennial.Found), stored
    document = json.loads(stored.value.text)
    assert document['whole'] == 1 and type(document['whole']) is int
    assert document['ratio'] == 1.0 and type(document['ratio']) is float
    assert document['price'] == '1.50'
    assert document['ident'] == '12345678-1234-5678-1234-567812345678'
    assert document['color'] == 'red'
    assert document['pair'] == [1, 2]
    assert document['big'] == 2**70
    assert datetime.fromisoformat(document['when'].replace('Z', '+00:00')) == WHEN
    assert ended == perennial.Completed(EVERYTHING)
    assert isinstance(ended, perennial.Completed) and isinstance(ended.value.pair, tuple)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_int_that_a_float_type_receives_is_stored_as_the_int_and_read_by_the_task_as_a_float(db_url: str) -> None:
    runtime = await _open(db_url)
    async with runtime:
        sent = await runtime.app.send(_echo_float, 1)  # pyright: ignore[reportArgumentType]  # SAFETY: the test sends an `int` to a task whose input is a `float` on purpose: it pins that the int is read as the float of the same value
        assert isinstance(sent, perennial.Sent), sent
        stored = await runtime.app.input(perennial.TaskRunRef.of_id(sent.run.id))
        await run_idle(runtime)
        ended = await runtime.app.wait(sent.run, max_wait=timedelta(seconds=5))
    assert isinstance(stored, perennial.Found) and stored.value.text == '1'
    assert ended == perennial.Completed(1.0) and isinstance(ended, perennial.Completed) and type(ended.value) is float


async def _run_with_stored_input(db_url: str, call: TaskCall, stored_json: str) -> perennial.sets.TaskWaitOutcome[object, object]:
    runtime = await _open(db_url)
    async with runtime:
        assert isinstance(await runtime.app.queues.pause('default', reason='hold'), perennial.Applied)
        sent = await call.send(runtime.app)
        assert isinstance(sent, perennial.Sent), sent
        async with await psycopg.AsyncConnection.connect(db_url, autocommit=True) as conn:
            await conn.execute(
                'UPDATE perennial.perennial_task_runs SET input = %s WHERE id = %s',
                (b'\x00' + stored_json.encode(), uuid_of(sent.run)),
            )
        assert isinstance(await runtime.app.queues.resume('default', reason='go'), perennial.Applied)
        await run_idle(runtime)
        return await runtime.app.wait(sent.run, max_wait=timedelta(seconds=5))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_stored_form_reads_as_its_type_an_int_as_a_float_a_z_text_as_a_datetime_a_list_as_a_tuple(db_url: str) -> None:
    stored = json.dumps(
        {
            'whole': 1,
            'ratio': 1,
            'price': '1.50',
            'when': '2030-01-02T03:04:05Z',
            'ident': '12345678-1234-5678-1234-567812345678',
            'color': 'red',
            'pair': [1, 2],
            'big': 2**70,
        }
    )
    ended = await _run_with_stored_input(db_url, task_call(_echo_everything, EVERYTHING), stored)
    assert ended == perennial.Completed(EVERYTHING)


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('call', 'stored_json'),
    [
        pytest.param(task_call(_echo_int, 1), '7.0', id='float-for-an-int'),
        pytest.param(task_call(_echo_int, 1), '"7"', id='text-for-an-int'),
        pytest.param(task_call(_echo_bool, True), '1', id='int-for-a-bool'),
        pytest.param(task_call(_echo_when, WHEN), '"not a date"', id='text-that-is-no-date'),
    ],
)
async def test_a_stored_value_that_does_not_fit_its_type_ends_the_task_and_the_read_does_not_raise(
    db_url: str, call: TaskCall, stored_json: str
) -> None:
    ended = await _run_with_stored_input(db_url, call, stored_json)
    _ = system_failure_text(ended)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_stored_value_that_does_not_fit_its_type_ends_as_stored_input_unreadable(db_url: str) -> None:
    ended = await _run_with_stored_input(db_url, task_call(_echo_int, 1), '7.0')
    failure = system_failure_text(ended)
    assert failure.code is perennial.BuiltInCode.STORED_INPUT_UNREADABLE


# --- the data of a declared error ---------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('number', 'expected'),
    [
        pytest.param(0, [1, 2], id='tuple'),
        pytest.param(1, [1, 2], id='set'),
        pytest.param(2, '1.5', id='decimal'),
        pytest.param(3, '2030-01-01T00:00:00+00:00', id='datetime'),
        pytest.param(4, '00000000-0000-0000-0000-000000000001', id='uuid'),
        pytest.param(5, 'red', id='enum'),
        pytest.param(6, {'x': 1}, id='dataclass'),
    ],
)
async def test_the_data_of_a_declared_error_is_stored_in_its_wire_form_and_the_error_comes_back_with_its_code(
    db_url: str, number: int, expected: object  # SAFETY: a pytest case value: the JSON form of the error data, of any JSON type
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        sent = await runtime.app.send(_fail_with_data, Num(n=number))
        assert isinstance(sent, perennial.Sent), sent
        await run_idle(runtime)
        ended = await runtime.app.wait(sent.run, max_wait=timedelta(seconds=5))
    assert ended == OddData(data=expected)


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('number', 'code'),
    [
        pytest.param(7, perennial.BuiltInCode.RETURN_TYPE_MISMATCH, id='opaque-object'),
        pytest.param(8, perennial.BuiltInCode.RETURN_VALUE_NOT_STORABLE, id='nan'),
        pytest.param(9, perennial.BuiltInCode.RETURN_VALUE_NOT_STORABLE, id='infinity'),
        pytest.param(10, perennial.BuiltInCode.RETURN_VALUE_NOT_STORABLE, id='int-with-5000-digits'),
        pytest.param(11, perennial.BuiltInCode.RETURN_VALUE_NOT_STORABLE, id='list-that-holds-itself'),
        pytest.param(12, perennial.BuiltInCode.RETURN_TYPE_MISMATCH, id='dict-with-an-opaque-value'),
    ],
)
async def test_a_declared_error_whose_data_cannot_be_stored_ends_the_run_with_the_code_of_its_fault(
    db_url: str, number: int, code: perennial.BuiltInCode
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        sent = await runtime.app.send(_fail_with_data, Num(n=number))
        assert isinstance(sent, perennial.Sent), sent
        await run_idle(runtime)
        ended = await runtime.app.wait(sent.run, max_wait=timedelta(seconds=5))
    assert system_failure_text(ended).code is code


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_cause_of_a_task_that_failed_on_its_data_does_not_hold_the_value_of_the_data(db_url: str) -> None:
    runtime = await _open(db_url)
    async with runtime:
        sent = await runtime.app.send(_fail_with_data, Num(n=12))
        assert isinstance(sent, perennial.Sent), sent
        await run_idle(runtime)
        ended = await runtime.app.wait(sent.run, max_wait=timedelta(seconds=5))
    failure = system_failure_text(ended)
    assert 'secret-marker' not in failure.detail
