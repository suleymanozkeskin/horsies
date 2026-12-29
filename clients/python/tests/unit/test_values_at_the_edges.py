"""Values that a careless codec changes or drops: a set in another order, a member that pydantic reads with another
meaning, a union member that takes the value of its neighbour, and values at the edge of what a type holds."""

from __future__ import annotations

import enum
import os
import subprocess
import sys
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Generic, Literal, TypeVar

import pydantic
import pytest
from pydantic.alias_generators import to_camel

import perennial

import perennial.sets
from perennial.core.codec import check_wire_type, decode_bytes, encode_value
from perennial.core.codec_failures import DatetimeOutsideUtcYears
from tests.wire_answer_calls import CoreStandIn, outcome_of, surface_over
from tests.wire_answer_samples import WireReplyBytes

_PACKAGE_ROOT = Path(__file__).resolve().parents[2]

_ENCODE_A_SET = """
from dataclasses import dataclass
from perennial import Err
from perennial.core.codec import encode_value

@dataclass(frozen=True)
class Tagged:
    tags: frozenset[str]
    groups: frozenset[frozenset[str]]

names = ('alpha', 'beta', 'gamma', 'delta', 'epsilon')
encoded = encode_value(Tagged(frozenset(names), frozenset({frozenset(names[:3]), frozenset(names[2:])})))
assert not isinstance(encoded, Err), encoded
print(encoded.value.decode())
"""


@perennial.task(
    'edge_rate',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
async def _rate(attempt: perennial.AsyncAttempt, value: float) -> perennial.TaskResult[int]:
    _ = (attempt, value)
    return perennial.Ok(1)


@perennial.task(
    'edge_due',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
async def _due(attempt: perennial.AsyncAttempt, value: datetime) -> perennial.TaskResult[int]:
    _ = (attempt, value)
    return perennial.Ok(1)


@dataclass(frozen=True)
class _Percent:
    share: int

    def __post_init__(self) -> None:
        if not 0 <= self.share <= 100:
            raise ValueError(f'{self.share} is not a percentage')


def _encoded_with_hash_seed(seed: str) -> str:
    environment = {**os.environ, 'PYTHONHASHSEED': seed, 'PYTHONPATH': str(_PACKAGE_ROOT)}
    ended = subprocess.run(
        [sys.executable, '-c', _ENCODE_A_SET], env=environment, capture_output=True, text=True, timeout=60, check=False
    )
    assert ended.returncode == 0, ended.stderr
    return ended.stdout


def test_a_set_has_the_same_wire_text_in_every_process() -> None:
    # Texts iterate in another order for each hash seed, and each worker process has its own seed.
    texts = {_encoded_with_hash_seed(seed) for seed in ('1', '2', '3')}
    assert len(texts) == 1, texts


@pytest.mark.parametrize(
    'instant',
    [
        pytest.param(datetime.min.replace(tzinfo=timezone(timedelta(hours=1))), id='before the year 1'),
        pytest.param(datetime.max.replace(tzinfo=timezone(timedelta(hours=-1))), id='after the year 9999'),
    ],
)
def test_a_datetime_outside_the_years_of_utc_is_refused_with_no_write(instant: datetime) -> None:
    encoded = encode_value(instant)
    assert isinstance(encoded, perennial.Err)
    assert isinstance(encoded.error, DatetimeOutsideUtcYears)
    _assert_input_refused(outcome_of(_unreached_app().send(_due, instant)))


def test_an_integer_above_the_range_of_a_float_is_refused_with_no_write() -> None:
    _assert_input_refused(outcome_of(_unreached_app().send(_rate, 10**400)))


def _unreached_app() -> perennial.AsyncPerennial:
    """An app whose core answers nothing that a call can read: a call that reaches it raises a defect."""
    return surface_over(CoreStandIn(True, WireReplyBytes(b'', b''))).app


def _assert_input_refused[R](outcome: perennial.sets.SendOutcome[R]) -> None:
    match outcome:
        case perennial.NotSent(reason=perennial.InvalidCall(code=perennial.InvalidCallCode.INPUT_REFUSED, field='input')):
            return
        case _:
            pytest.fail(f'the send answered {outcome!r}')


@pytest.mark.parametrize(
    ('stored', 'value_type'),
    [
        pytest.param(b'1' + b'0' * 400, float, id='an integer above the range of a float'),
        pytest.param(b'1' + b'0' * 30, timedelta, id='a length above the range of a timedelta'),
        pytest.param(b'1' * 5000, int, id='an integer with more digits than Python reads'),
        pytest.param(b'{"share":101}', _Percent, id='a value that the class refuses'),
    ],
)
def test_a_stored_value_that_its_type_cannot_hold_does_not_decode(stored: bytes, value_type: type[object]) -> None:
    decoded = decode_bytes(stored, value_type)
    assert isinstance(decoded, perennial.Err), decoded


# --- pydantic models ------------------------------------------------------------------------------------------------


class _Pause(pydantic.BaseModel):
    wait: timedelta
    token: bytes


@dataclass(frozen=True)
class _PauseRecord:
    wait: timedelta
    token: bytes


class _Plan(pydantic.BaseModel):
    first: _Pause
    rest: list[_Pause]
    by_name: dict[str, timedelta]
    last: timedelta | None
    record: _PauseRecord


class _StrictPlan(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(strict=True)
    at: datetime
    wait: timedelta


class _LimitedPlan(pydantic.BaseModel):
    wait: Annotated[timedelta, pydantic.Field(gt=timedelta(0))]


class _Nap(pydantic.BaseModel):
    kind: Literal['nap']
    length: timedelta


class _Call(pydantic.BaseModel):
    kind: Literal['call']
    sound: bytes


class _Pet(pydantic.BaseModel):
    act: Annotated[_Nap | _Call, pydantic.Field(discriminator='kind')]


class _Waits(pydantic.RootModel[list[timedelta]]):
    pass


_Item = TypeVar('_Item')


class _Box(pydantic.BaseModel, Generic[_Item]):
    item: _Item


class _RunOfModel(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(arbitrary_types_allowed=True)
    run: perennial.TaskRunId


class _Currency(enum.StrEnum):
    EURO = 'eur'


class _Version(enum.IntEnum):
    ONE = 1


class _CamelPlan(pydantic.BaseModel):
    """A one-word field has an alias that is its own name."""

    model_config = pydantic.ConfigDict(alias_generator=to_camel, populate_by_name=True)
    when: datetime
    id: uuid.UUID
    price: Decimal
    first_wait: timedelta


class _TaggedPayment(pydantic.BaseModel):
    kind: Literal[_Currency.EURO]
    version: Literal[_Version.ONE]
    wait: timedelta


@dataclass(frozen=True)
class _TaggedRecord:
    kind: Literal[_Currency.EURO]
    version: Literal[_Version.ONE]


type _Json = dict[str, _Json] | list[_Json] | str | int | float | bool | None


@dataclass(frozen=True)
class _Event:
    name: str
    payload: _Json


type _Tree[Leaf] = list[_Tree[Leaf]] | Leaf


@dataclass(frozen=True)
class _Growing[Value]:
    """A type that holds itself with larger type arguments in each step."""

    value: Value
    inner: _Growing[list[Value]] | None = None


_SECOND = timedelta(seconds=1)
_PARSED_RUN = perennial.TaskRunId.parse('tr_AQEBkvawAABwAIAAAAAAAAChLWLsQw')
assert isinstance(_PARSED_RUN, perennial.Ok)
_RUN_ID = _PARSED_RUN.value
_PAUSE = _Pause(wait=_SECOND, token=b'\x00\x01\xff')


@pytest.mark.parametrize(
    ('value', 'value_type'),
    [
        pytest.param(_PAUSE, _Pause, id='a length and bytes'),
        pytest.param(
            _Plan(first=_PAUSE, rest=[_PAUSE], by_name={'a': _SECOND}, last=_SECOND, record=_PauseRecord(_SECOND, b'\xff')),
            _Plan,
            id='nested in models, lists, dicts and records',
        ),
        pytest.param(_StrictPlan(at=datetime(2026, 1, 1, tzinfo=timezone.utc), wait=_SECOND), _StrictPlan, id='a strict model'),
        pytest.param(_LimitedPlan(wait=_SECOND), _LimitedPlan, id='a field with a constraint'),
        pytest.param(_Pet(act=_Call(kind='call', sound=b'\x00')), _Pet, id='a union with a discriminator'),
        pytest.param(_Waits([_SECOND]), _Waits, id='a root model'),
        pytest.param(_Box[timedelta](item=_SECOND), _Box[timedelta], id='a generic model'),
        pytest.param(_RunOfModel(run=_RUN_ID), _RunOfModel, id='a run id'),
        pytest.param(
            _CamelPlan(when=datetime(2026, 1, 1, tzinfo=timezone.utc), id=uuid.UUID(int=5), price=Decimal('1.5'), first_wait=_SECOND),
            _CamelPlan,
            id='an alias that is the name of its field',
        ),
        pytest.param(
            _TaggedPayment(kind=_Currency.EURO, version=_Version.ONE, wait=_SECOND), _TaggedPayment, id='literals of enum members'
        ),
    ],
)
# SAFETY: `value` is an instance of `value_type`, and each case has a class of its own.
def test_a_pydantic_model_that_check_accepts_reads_back_as_the_same_value(value: object, value_type: type[object]) -> None:
    assert check_wire_type(value_type, subject='input') == []
    encoded = encode_value(value)
    assert isinstance(encoded, perennial.Ok), encoded
    decoded = decode_bytes(encoded.value, value_type)
    assert decoded == perennial.Ok(value)


class _RenamedPause(pydantic.BaseModel):
    """Fields that read a stored value under its older name, or inside an older record."""

    wait: timedelta = pydantic.Field(validation_alias=pydantic.AliasChoices('wait', 'pause'))
    grace: timedelta = pydantic.Field(validation_alias=pydantic.AliasPath('limits', 'grace'), default=timedelta(0))
    last: timedelta = pydantic.Field(validation_alias=pydantic.AliasPath('steps', -1), default=timedelta(0))


def test_a_model_field_that_reads_an_older_stored_form_through_an_alias_gets_the_value_of_the_wire_form() -> None:
    stored = b'{"pause":1000000,"limits":{"grace":2000000,"other":1},"steps":[1,3000000]}'
    decoded = decode_bytes(stored, _RenamedPause)
    assert isinstance(decoded, perennial.Ok), decoded
    # SAFETY: the decoder gives an instance of the type that it was asked for.
    read = decoded.value
    assert isinstance(read, _RenamedPause)
    assert (read.wait, read.grace, read.last) == (_SECOND, 2 * _SECOND, 3 * _SECOND)
    shorter = decode_bytes(b'{"pause":1000000,"limits":{},"steps":[]}', _RenamedPause)
    assert isinstance(shorter, perennial.Ok), shorter


@pytest.mark.parametrize(
    ('value', 'union'),
    [
        pytest.param(1, float | int, id='an integer beside a float'),
        pytest.param(1.0, float | int, id='a float beside an integer'),
        pytest.param(5, Decimal | int, id='an integer beside a decimal'),
        pytest.param(Decimal(5), int | Decimal, id='a decimal beside an integer'),
        pytest.param(_SECOND, float | timedelta, id='a length beside a float'),
    ],
)
# SAFETY: `union` is a type expression, and Python 3.13 has no type for those. `value` is a number of one of its members.
def test_a_number_in_a_union_reads_back_as_the_member_that_wrote_it(value: object, union: object) -> None:
    encoded = encode_value(value)
    assert isinstance(encoded, perennial.Ok), encoded
    decoded = decode_bytes(encoded.value, union)
    assert isinstance(decoded, perennial.Ok), decoded
    assert (type(decoded.value), decoded.value) == (type(value), value)


class _Mode(enum.Enum):
    FAST = 'fast'
    SLOW = 'slow'


@pytest.mark.parametrize(
    ('value', 'declared'),
    [
        pytest.param(_Mode.FAST, Literal[_Mode.FAST, _Mode.SLOW], id='an enum member'),
        pytest.param(b'\x00\xff', Literal[b'\x00\xff'], id='bytes'),
        pytest.param('fast', Literal['fast'], id='a text'),
    ],
)
# SAFETY: `declared` is a `Literal` type expression, and Python 3.13 has no type for those. `value` is one that it names.
def test_a_literal_reads_back_as_the_value_that_its_type_names(value: object, declared: object) -> None:
    encoded = encode_value(value)
    assert isinstance(encoded, perennial.Ok), encoded
    decoded = decode_bytes(encoded.value, declared)
    assert decoded == perennial.Ok(value)
    assert isinstance(decode_bytes(b'"other"', declared), perennial.Err)


# --- types that hold themselves ---------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ('value', 'value_type'),
    [
        pytest.param(_Event('paid', {'a': [1, 'b', None, {'c': 2.5}], 'd': True}), _Event, id='an alias of a JSON value'),
        pytest.param([[1], 2, [[3]]], _Tree[int], id='a generic alias'),
        pytest.param(_TaggedRecord(_Currency.EURO, _Version.ONE), _TaggedRecord, id='a record with literals of enum members'),
    ],
)
# SAFETY: `value_type` is a class or a generic alias, and Python 3.13 has no type for both. `value` is a value of it.
def test_a_value_of_a_type_that_names_itself_reads_back_as_the_same_value(value: object, value_type: object) -> None:
    assert check_wire_type(value_type, subject='input') == []
    encoded = encode_value(value)
    assert isinstance(encoded, perennial.Ok), encoded
    assert decode_bytes(encoded.value, value_type) == perennial.Ok(value)


def test_a_type_that_grows_in_each_step_is_one_problem_that_says_so() -> None:
    (problem,) = check_wire_type(_Growing[int], subject='input')
    assert problem[0] == 'input' and 'has no end' in problem[1], problem
