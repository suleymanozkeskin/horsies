# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""What a task input and a task result may hold, on the test runtime: the JSON rules of the codec (keys, surrogates,
non-finite numbers, tuples and sets, big integers), the stored value limit counted in UTF-8 bytes, and the cut of the
text of an exception."""

from __future__ import annotations

import dataclasses
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Annotated, Any, Literal, Never

import psycopg
import pydantic
import pytest

import perennial

import perennial.sets
from tests.flow_support import Num, open_runtime, run_idle, table_count
from tests.outcome_support import system_failure_text
from tests.ss_support import uuid_of
from tests.task_support import WEEK, shared_task

MIB = 1024 * 1024
STORED_VALUE_LIMIT = 8 * MIB
STORED_FORM_OVERHEAD = 3  # the codec header byte and the two quotes of a JSON text


class BigError(perennial.Error, code='PU_BIG_ERROR'):
    text: str


@shared_task('pu_echo_any', retention=WEEK)
# SAFETY: the echo task takes any value: the tests send values that the codec accepts and values that it refuses
async def _echo_any(attempt: perennial.AsyncAttempt, value: Any) -> perennial.TaskResult[Any, BigError]:
    _ = attempt
    return perennial.Ok(value)


@shared_task('pu_echo_text', retention=WEEK)
async def _echo_text(attempt: perennial.AsyncAttempt, value: str) -> perennial.TaskResult[str, BigError]:
    _ = attempt
    return perennial.Ok(value)


type _Nested = list[_Nested]
"""A list of lists, as deep as the test builds it."""


def _cycle() -> _Nested:
    looped: _Nested = []
    looped.append(looped)
    return looped


@shared_task('pu_make_result', retention=WEEK)
async def _make_result(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[Any, BigError]:
    _ = attempt
    match value.n:
        case 1:
            return perennial.Ok({1: 2})
        case 2:
            return perennial.Ok('\ud800')
        case 3:
            return perennial.Ok(float('nan'))
        case 4:
            return perennial.Ok(_cycle())
        case 5:
            raise ValueError('é' * 200_000)
        case 6:
            raise ValueError('')
        case 7:
            return perennial.Err(BigError(text='y' * 300_000))
        case _:
            return perennial.Ok(None)


DEFINITIONS = perennial.Definitions(tasks=(_echo_any, _echo_text, _make_result))


async def _open(db_url: str) -> perennial.TestRuntime:
    return await open_runtime(DEFINITIONS, db_url)


async def _send_and_wait[In, T, E: perennial.Error](
    runtime: perennial.TestRuntime, task: perennial.Task[In, T, E], value: In
) -> perennial.sets.TaskWaitOutcome[T, E]:
    sent = await runtime.app.send(task, value)
    assert isinstance(sent, perennial.Sent), sent
    await run_idle(runtime)
    return await runtime.app.wait(sent.run, max_wait=timedelta(seconds=10))


# --- the JSON rules of an input ---------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('value', 'phrase'),
    [
        pytest.param({1: 2}, 'key must be str', id='int-key'),
        pytest.param({1: 2, 'a': 3}, 'key must be str', id='mixed-keys'),
        pytest.param({(1, 2): 3}, 'key must be str', id='tuple-key'),
        pytest.param({'outer': {1: 2}}, 'key must be str', id='nested-int-key'),
        pytest.param('\ud800', 'lone UTF-16 surrogate', id='surrogate-value'),
        pytest.param({'\ud800': 1}, 'lone UTF-16 surrogate', id='surrogate-key'),
        pytest.param(['ok', '\ud800'], 'lone UTF-16 surrogate', id='surrogate-in-list'),
        pytest.param(float('nan'), 'non-finite', id='nan'),
        pytest.param(float('inf'), 'non-finite', id='infinity'),
        pytest.param(float('-inf'), 'non-finite', id='negative-infinity'),
    ],
)
async def test_an_input_that_json_cannot_hold_is_refused_as_input_refused_with_its_cause_and_nothing_is_written(
    db_url: str, value: object, phrase: str  # SAFETY: a pytest case value: a payload that the codec refuses, of any type
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        refused = await runtime.app.send(_echo_any, value)
        written = await table_count(db_url, 'perennial_task_runs')
    assert isinstance(refused, perennial.NotSent) and isinstance(refused.reason, perennial.InvalidCall), refused
    assert refused.reason.code is perennial.InvalidCallCode.INPUT_REFUSED
    assert phrase in refused.reason.detail, refused.reason.detail
    assert written == 0


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('value', 'expected'),
    [
        pytest.param({'a': 1, 'b': 2}, {'a': 1, 'b': 2}, id='string-keys'),
        pytest.param({}, {}, id='empty-dict'),
        pytest.param([1, 2, 3], [1, 2, 3], id='list'),
        pytest.param((1, 2), [1, 2], id='tuple-as-list'),
        pytest.param({1, 2}, [1, 2], id='set-as-list'),
        pytest.param([(1, 2), [3]], [[1, 2], [3]], id='tuple-in-list'),
        pytest.param(None, None, id='none'),
        pytest.param('', '', id='empty-text'),
        pytest.param({'text': 'héllo 😀 日本語 \ufffd'}, {'text': 'héllo 😀 日本語 \ufffd'}, id='unicode'),
        pytest.param([10**400], [10**400], id='integer-past-the-float-range'),
        pytest.param({'a': [{'b': 1}, {'b': 2}]}, {'a': [{'b': 1}, {'b': 2}]}, id='same-key-in-separate-objects'),
    ],
)
async def test_an_input_that_json_can_hold_comes_back_as_its_json_value_a_tuple_and_a_set_as_a_list(
    db_url: str, value: object, expected: object  # SAFETY: pytest case values: a payload that the codec accepts, and its JSON form
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        ended = await _send_and_wait(runtime, _echo_any, value)
    assert ended == perennial.Completed(expected)


# --- the JSON rules of a result ---------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('number', 'phrase'),
    [
        pytest.param(1, 'key must be str', id='int-key'),
        pytest.param(2, 'lone UTF-16 surrogate', id='surrogate'),
        pytest.param(3, 'non-finite', id='nan'),
        pytest.param(4, 'nesting', id='list-that-holds-itself'),
    ],
)
async def test_a_result_that_json_cannot_hold_ends_the_task_as_a_system_failure_that_names_the_cause_and_stores_no_value(
    db_url: str, number: int, phrase: str
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        ended = await _send_and_wait(runtime, _make_result, Num(n=number))
    failure = system_failure_text(ended)
    assert phrase in failure.detail, failure.detail


# --- the stored value limit, counted in UTF-8 bytes --------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_input_whose_stored_form_is_at_the_limit_is_sent_and_one_byte_more_is_refused_with_the_sizes(
    db_url: str,
) -> None:
    at_limit = 'a' * (STORED_VALUE_LIMIT - STORED_FORM_OVERHEAD)
    runtime = await _open(db_url)
    async with runtime:
        accepted = await runtime.app.send(_echo_text, at_limit)
        refused = await runtime.app.send(_echo_text, at_limit + 'a')
        written = await table_count(db_url, 'perennial_task_runs')
    assert isinstance(accepted, perennial.Sent), accepted
    assert isinstance(refused, perennial.NotSent) and isinstance(refused.reason, perennial.DeployError), refused
    assert refused.reason.code is perennial.DeployCode.VALUE_OVER_REGISTERED_LIMIT
    assert f'{STORED_VALUE_LIMIT + 1} bytes exceeds limit of {STORED_VALUE_LIMIT} bytes' in refused.reason.detail
    assert written == 1


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_text_of_two_byte_characters_is_counted_in_bytes_so_half_the_limit_in_characters_is_refused(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        refused = await runtime.app.send(_echo_text, 'é' * (STORED_VALUE_LIMIT // 2))
        accepted = await runtime.app.send(_echo_text, 'é' * (STORED_VALUE_LIMIT // 2 - 10))
    assert isinstance(refused, perennial.NotSent) and isinstance(refused.reason, perennial.DeployError), refused
    assert refused.reason.code is perennial.DeployCode.VALUE_OVER_REGISTERED_LIMIT
    assert isinstance(accepted, perennial.Sent), accepted


# --- the text of an exception ------------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_text_of_an_unhandled_exception_is_cut_at_65536_bytes_on_a_character_edge_and_names_the_exception(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        ended = await _send_and_wait(runtime, _make_result, Num(n=5))
    failure = system_failure_text(ended)
    assert failure.code is perennial.BuiltInCode.UNHANDLED_EXCEPTION
    encoded = failure.detail.encode('utf-8')
    assert len(encoded) == 65_536
    assert failure.detail.startswith('ValueError: é')
    assert failure.detail.endswith('é')


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_exception_with_no_message_is_stored_whole_as_its_type_name_and_an_empty_message(db_url: str) -> None:
    runtime = await _open(db_url)
    async with runtime:
        ended = await _send_and_wait(runtime, _make_result, Num(n=6))
    failure = system_failure_text(ended)
    assert failure.detail == 'ValueError: '


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_declared_error_with_a_field_of_300000_characters_is_stored_whole(db_url: str) -> None:
    runtime = await _open(db_url)
    async with runtime:
        ended = await _send_and_wait(runtime, _make_result, Num(n=7))
    assert ended == BigError(text='y' * 300_000)


# --- a stored input written by an older shape of the model --------------------------------------------------------


class Vehicle(pydantic.BaseModel):
    registration_year: int = pydantic.Field(validation_alias=pydantic.AliasChoices('registration_year', 'register_year'))
    label: str = 'unknown'


@dataclass(frozen=True)
class Plain:
    model: str
    km: int


@shared_task('pu_vehicle', retention=WEEK)
async def _vehicle(attempt: perennial.AsyncAttempt, value: Vehicle) -> perennial.TaskResult[Vehicle, BigError]:
    _ = attempt
    return perennial.Ok(value)


@shared_task('pu_plain', retention=WEEK)
async def _plain(attempt: perennial.AsyncAttempt, value: Plain) -> perennial.TaskResult[Plain, BigError]:
    _ = attempt
    return perennial.Ok(value)


async def _run_with_stored_input[In, T, E: perennial.Error](
    db_url: str, task: perennial.Task[In, T, E], sent_value: In, stored_json: str
) -> perennial.sets.TaskWaitOutcome[T, E]:
    runtime = await open_runtime(perennial.Definitions(tasks=(task,)), db_url)
    async with runtime:
        assert isinstance(await runtime.app.queues.pause('default', reason='hold'), perennial.Applied)
        sent = await runtime.app.send(task, sent_value)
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
async def test_a_stored_input_that_names_a_field_by_its_old_name_reads_through_the_alias_and_a_new_send_writes_the_new_name(
    db_url: str,
) -> None:
    old = await _run_with_stored_input(db_url, _vehicle, Vehicle(registration_year=1), '{"register_year":2001}')
    new_runtime = await open_runtime(perennial.Definitions(tasks=(_vehicle,)), db_url)
    async with new_runtime:
        sent = await new_runtime.app.send(_vehicle, Vehicle(registration_year=2002))
        assert isinstance(sent, perennial.Sent), sent
        stored = await new_runtime.app.input(perennial.TaskRunRef.of_id(sent.run.id))
        await run_idle(new_runtime)
        new = await new_runtime.app.wait(sent.run, max_wait=timedelta(seconds=5))
    assert old == perennial.Completed(Vehicle(registration_year=2001, label='unknown'))
    assert new == perennial.Completed(Vehicle(registration_year=2002, label='unknown'))
    assert isinstance(stored, perennial.Found) and '"registration_year":2002' in stored.value.text
    assert 'register_year' not in stored.value.text


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_stored_input_with_a_field_that_its_type_no_longer_names_is_unreadable_and_names_its_place_for_a_model_and_a_dataclass(
    db_url: str,
) -> None:
    """The strict-records rule: a key that the input type does not name would be dropped, so the stored input does not
    read (`register_year` is a validation alias of the model, so the model names it; `km` it does not)."""
    model_end = await _run_with_stored_input(
        db_url, _vehicle, Vehicle(registration_year=1), '{"registration_year":2005,"register_year":1,"km":10}'
    )
    plain_end = await _run_with_stored_input(
        db_url, _plain, Plain(model='A', km=1), '{"model":"A1","km":10,"register_year":1999}'
    )
    for end in (model_end, plain_end):
        failure = system_failure_text(end)
        assert failure.code is perennial.BuiltInCode.STORED_INPUT_UNREADABLE, end
        assert '[entry 2]: the member is not named by its type' in failure.detail, end


# --- the nesting bound of an input ----------------------------------------------------------------------------------


def _nested(levels: int) -> _Nested:
    """A list that is `levels` lists deep (the innermost list is empty)."""
    value: _Nested = []
    for _ in range(levels - 1):
        value = [value]
    return value


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_input_nested_200_levels_deep_is_sent_and_one_level_more_is_refused_naming_the_bound(db_url: str) -> None:
    runtime = await _open(db_url)
    async with runtime:
        ended = await _send_and_wait(runtime, _echo_any, _nested(200))
        refused = await runtime.app.send(_echo_any, _nested(201))
        written = await table_count(db_url, 'perennial_task_runs')
    assert isinstance(ended, perennial.Completed), ended
    assert isinstance(refused, perennial.NotSent) and isinstance(refused.reason, perennial.InvalidCall), refused
    assert refused.reason.code is perennial.InvalidCallCode.INPUT_REFUSED
    assert refused.reason.detail == 'value nesting depth exceeds 200'
    assert written == 1


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_dict_that_holds_itself_is_refused_as_an_input_and_nothing_is_written(db_url: str) -> None:
    looped: dict[str, Any] = {}  # SAFETY: a dict that holds itself: the test builds a loop on purpose
    looped['self'] = looped
    runtime = await _open(db_url)
    async with runtime:
        refused = await runtime.app.send(_echo_any, looped)
        written = await table_count(db_url, 'perennial_task_runs')
    assert isinstance(refused, perennial.NotSent) and isinstance(refused.reason, perennial.InvalidCall), refused
    assert refused.reason.code is perennial.InvalidCallCode.INPUT_REFUSED
    assert written == 0


# --- the shapes of a result -----------------------------------------------------------------------------------------


class VariantA(pydantic.BaseModel):
    kind: Literal['a'] = 'a'
    x: int


class VariantB(pydantic.BaseModel):
    kind: Literal['b'] = 'b'
    y: str


class SubVariantA(VariantA):
    extra: int = 0


Shape = Annotated[VariantA | VariantB, pydantic.Field(discriminator='kind')]


@dataclasses.dataclass(slots=True)
class Slotted:
    x: int
    c: int


@dataclass(frozen=True)
class Stamped:
    when: datetime
    blob: str
    value: float


def _shape_task(
    name: str, result_type: object  # SAFETY: a Python type expression, which the standard library cannot type
) -> perennial.Task[Num, object, Never]:
    async def make(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[object]:
        _ = attempt
        aware = datetime(2030, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
        match value.n:
            case 1:
                return perennial.Ok([VariantA(x=1), VariantB(y='z'), VariantA(x=3)])
            case 2:
                return perennial.Ok([VariantA.model_construct(kind='zzz', x=1)])
            case 3:
                return perennial.Ok([Slotted(x=1, c=2)])
            case 4:
                slotted = Slotted(x=1, c=2)
                del slotted.c
                return perennial.Ok([slotted])
            case 5:
                return perennial.Ok(Stamped(when=aware, blob='b' * 1000, value=1.5))
            case 6:
                return perennial.Ok([Stamped(when=aware, blob='b', value=1.0), Stamped(when=aware, blob='b', value=float('inf'))])
            case 7:
                return perennial.Ok([SubVariantA(x=1, extra=5)])
            case 8:
                return perennial.Ok([VariantA(x=n) for n in range(1000)])
            case _:
                return perennial.Ok(Stamped(when=datetime(2030, 1, 2), blob='b', value=1.0))

    # The annotations are set here as objects: this module uses string annotations, and the result type is a local.
    make.__annotations__ = {'attempt': perennial.AsyncAttempt, 'value': Num, 'return': result_type}
    return shared_task(name, retention=WEEK)(make)


_SHAPES = _shape_task('pu_shapes', perennial.TaskResult[list[Shape]])
_SLOTTED = _shape_task('pu_slotted', perennial.TaskResult[list[Slotted]])
_STAMPED = _shape_task('pu_stamped', perennial.TaskResult[Stamped])
_STAMPS = _shape_task('pu_stamps', perennial.TaskResult[list[Stamped]])
_BASES = _shape_task('pu_bases', perennial.TaskResult[list[VariantA]])
_SHAPE_DEFINITIONS = perennial.Definitions(tasks=(_SHAPES, _SLOTTED, _STAMPED, _STAMPS, _BASES))


async def _make(db_url: str, task: perennial.Task[Num, object, Never], number: int) -> perennial.sets.TaskWaitOutcome[object, Never]:
    runtime = await open_runtime(_SHAPE_DEFINITIONS, db_url)
    async with runtime:
        return await _send_and_wait(runtime, task, Num(n=number))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_tagged_union_result_of_three_variants_and_of_a_thousand_rows_comes_back_with_each_variant(
    db_url: str,
) -> None:
    three = await _make(db_url, _SHAPES, 1)
    many = await _make(db_url, _SHAPES, 8)
    assert three == perennial.Completed([VariantA(x=1), VariantB(y='z'), VariantA(x=3)])
    assert isinstance(many, perennial.Completed) and many.value == [VariantA(x=n) for n in range(1000)]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_tagged_value_with_a_tag_that_no_variant_holds_fails_the_task_and_the_wait_does_not_raise(
    db_url: str,
) -> None:
    ended = await _make(db_url, _SHAPES, 2)
    assert isinstance(ended, perennial.NotCompleted), ended


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_slotted_dataclass_result_comes_back_and_one_whose_slot_was_deleted_fails_the_task_naming_the_slot(
    db_url: str,
) -> None:
    whole = await _make(db_url, _SLOTTED, 3)
    deleted = await _make(db_url, _SLOTTED, 4)
    assert whole == perennial.Completed([Slotted(x=1, c=2)])
    failure = system_failure_text(deleted)
    # The encode of the returned value reads the slot, so the raise is of the encode, not of the body.
    assert failure.code is perennial.BuiltInCode.RESULT_ENCODE_RAISED, failure
    assert failure.detail.startswith('the encode of the returned value raised AttributeError: '), failure.detail
    assert "has no attribute 'c'" in failure.detail, failure.detail


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_record_with_an_aware_datetime_and_a_long_text_comes_back_whole_and_a_naive_datetime_fails_the_task(
    db_url: str,
) -> None:
    whole = await _make(db_url, _STAMPED, 5)
    naive = await _make(db_url, _STAMPED, 9)
    assert whole == perennial.Completed(
        Stamped(when=datetime(2030, 1, 2, 3, 4, 5, tzinfo=timezone.utc), blob='b' * 1000, value=1.5)
    )
    failure = system_failure_text(naive)
    assert 'naive datetime is not allowed on wire' in failure.detail


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_list_of_records_with_an_infinite_float_in_the_second_fails_the_task_naming_the_float(db_url: str) -> None:
    ended = await _make(db_url, _STAMPS, 6)
    failure = system_failure_text(ended)
    assert 'non-finite float' in failure.detail


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_result_of_a_subclass_with_a_member_that_the_declared_type_does_not_name_fails_naming_its_place(
    db_url: str,
) -> None:
    """The strict-records rule: storing the declared base type would drop `extra`, so the return does not fit."""
    ended = await _make(db_url, _BASES, 7)
    failure = system_failure_text(ended)
    assert failure.code is perennial.BuiltInCode.RETURN_TYPE_MISMATCH, ended
    assert '[entry 2]: the member is not named by its type' in failure.detail, ended
