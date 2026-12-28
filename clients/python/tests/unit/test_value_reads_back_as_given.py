"""A stored value reads back equal to the value that was given. A class with code of its own can change a field when a reader
makes it: such a value is refused before it is stored, and a value that reads back equal passes. A plain type is not compared."""

from __future__ import annotations

import dataclasses
from dataclasses import dataclass
from typing import Annotated, Any

import pydantic
import pytest

import perennial
from perennial import Err, Ok
from perennial.core import read_back
from perennial.core.codec import WalkWork, check_wire_type
from perennial.core.codec_failures import ReadsBackAsAnother
from perennial.core.compile import _task_result_in_pieces  # pyright: ignore[reportPrivateUsage]  # SAFETY: the end of a task body has no public form without a worker
from perennial.core.declared_members import encode_as_declared
from perennial.core.durable import durable_return_in_pieces
from perennial.core.pieces import at_once
from perennial.core.read_back import read_can_differ


@dataclass
class Counted:
    name: str
    count: int = dataclasses.field(default=0, init=False)


def _counted(count: int) -> Counted:
    value = Counted('a')
    value.count = count
    return value


@dataclass
class Doubled:
    size: int

    def __post_init__(self) -> None:
        self.size *= 2


class DoubledModel(pydantic.BaseModel):
    size: int

    def model_post_init(self, context: Any, /) -> None:  # SAFETY: pydantic gives the validation context, of any type
        self.size *= 2


class DoubledByValidator(pydantic.BaseModel):
    size: int

    @pydantic.field_validator('size')
    @classmethod
    def _double(cls, size: int) -> int:
        return size * 2


def _double(size: int) -> int:
    return size * 2


class DoubledByMark(pydantic.BaseModel):
    size: Annotated[int, pydantic.AfterValidator(_double)]


class DoubledItems(pydantic.BaseModel):
    sizes: list[Annotated[int, pydantic.AfterValidator(_double)]]


class DoubledByInit(pydantic.BaseModel):
    size: int

    def __init__(self, *, size: int) -> None:
        super().__init__(size=size * 2)


@dataclass(init=False)
class DoubledByOwnInit:
    size: int

    def __init__(self, size: int) -> None:
        self.size = size * 2


@dataclass
class Trimmed:
    """Its constructor changes a value at most once, so the value of an instance reads back equal."""

    name: str

    def __post_init__(self) -> None:
        self.name = self.name.strip()


@dataclass
class Order:
    lines: list[Doubled]


@dataclass
class Plain:
    size: int


class PlainModel(pydantic.BaseModel):
    size: Annotated[int, pydantic.Field(ge=0)]


class SizeRefused(perennial.Error, code='SIZE_REFUSED'):
    size: int

    def __post_init__(self) -> None:
        object.__setattr__(self, 'size', self.size * 2)


CHANGED = [
    pytest.param(_counted(7), Counted, 'count', 'Counted', id='field-with-init-false'),
    pytest.param(Doubled(3), Doubled, 'size', 'Doubled', id='post-init'),
    pytest.param(DoubledModel(size=3), DoubledModel, 'size', 'DoubledModel', id='model-post-init'),
    pytest.param(DoubledByValidator(size=3), DoubledByValidator, 'size', 'DoubledByValidator', id='field-validator'),
    pytest.param(DoubledByMark(size=3), DoubledByMark, 'size', 'DoubledByMark', id='validator-beside-the-type'),
    pytest.param(DoubledItems(sizes=[3]), DoubledItems, 'sizes[0]', 'DoubledItems', id='validator-inside-the-type'),
    pytest.param(DoubledByInit(size=3), DoubledByInit, 'size', 'DoubledByInit', id='own-init-of-a-model'),
    pytest.param(DoubledByOwnInit(3), DoubledByOwnInit, 'size', 'DoubledByOwnInit', id='own-init-of-a-dataclass'),
    pytest.param([Doubled(0), Doubled(3)], list[Doubled], '[1].size', 'Doubled', id='item-of-a-list'),
    pytest.param({'k': Doubled(3)}, dict[str, Doubled], '[entry 0].size', 'Doubled', id='value-of-a-mapping'),
    pytest.param(Order([Doubled(3)]), Order, 'lines[0].size', 'Doubled', id='record-in-a-record'),
]


@pytest.mark.parametrize(('value', 'declared', 'path', 'record'), CHANGED)
# SAFETY: the cases give a user value of any type and the declared type expression.
def test_a_value_that_reads_back_as_another_one_is_refused_with_its_type_and_field(
    value: object, declared: object, path: str, record: str
) -> None:
    refused = encode_as_declared(value, declared)
    assert refused == Err(ReadsBackAsAnother(record, path=path)), refused


@pytest.mark.parametrize(
    ('value', 'declared'),
    [
        pytest.param(_counted(0), Counted, id='field-with-init-false-at-its-default'),
        pytest.param(Doubled(0), Doubled, id='post-init-that-changes-nothing'),
        pytest.param(Trimmed(' a '), Trimmed, id='post-init-that-changes-once'),
    ],
)
def test_a_value_of_such_a_class_that_reads_back_equal_is_stored(value: object, declared: object) -> None:  # SAFETY: as above
    assert read_can_differ(declared)
    assert isinstance(encode_as_declared(value, declared), Ok)


@pytest.mark.parametrize('declared', [int, str, list[int], dict[str, Plain], Plain, PlainModel, tuple[Plain, PlainModel], Plain | None, object])
def test_a_plain_type_is_not_compared(declared: object, monkeypatch: pytest.MonkeyPatch) -> None:  # SAFETY: a type expression
    assert not read_can_differ(declared)

    def _no_second_encode(_value: object) -> Ok[bytes]:  # SAFETY: takes the value of `encode_value`, of any type
        raise AssertionError('a plain type is not written a second time')

    monkeypatch.setattr(read_back, 'encode_in_pieces', _no_second_encode)
    assert read_back.difference_after_read(b'1', 1, declared) is None


def test_a_task_body_that_returns_such_a_value_ends_with_the_code_that_names_it() -> None:
    end = at_once(_task_result_in_pieces(Ok(Doubled(3)), Doubled, WalkWork(limit=None)), None)
    assert end['error_code'] == 'RESULT_DOES_NOT_READ_BACK', end
    message = str(end['error_message'])
    assert 'size: Doubled reads back with another value' in message, message
    assert '6' not in message and '12' not in message, 'the text holds no part of the value'


def test_the_data_of_a_declared_error_has_the_same_rule() -> None:
    end = at_once(_task_result_in_pieces(Err(SizeRefused(3)), int, WalkWork(limit=None)), None)
    assert end['error_code'] == 'RESULT_DOES_NOT_READ_BACK', end
    assert 'size: SizeRefused reads back' in str(end['error_message']), end


@pytest.mark.parametrize(('result', 'text'), [(Ok(Doubled(3)), 'size: Doubled reads back'), (Err(SizeRefused(3)), 'size: SizeRefused reads back')])
def test_the_return_of_such_a_value_from_a_durable_body_is_refused_with_its_own_reason(result: object, text: str) -> None:  # SAFETY: `Ok` or `Err` of a case
    end = at_once(durable_return_in_pieces(result, Doubled), None)
    assert (end['kind'], end['error_code']) == ('RETURN_REFUSED', 'RESULT_DOES_NOT_READ_BACK'), end
    assert text in str(end['message'])


def test_a_tuple_with_an_unpacked_part_has_no_wire_form() -> None:
    """Its stored form could not be read: the reader has one type for each item, or one type for all of them."""
    for declared in (tuple[int, *tuple[bool, ...]], tuple[*tuple[int, int], str], list[tuple[int, *tuple[bool, ...]]]):
        [(place, detail)] = check_wire_type(declared, subject='task `t`.input')
        assert place == 'task `t`.input'
        assert 'has an unpacked part' in detail
    for declared in (tuple[int, bool], tuple[int, ...], tuple[()]):
        assert check_wire_type(declared, subject='task `t`.input') == []
