"""A program gets back each value that it gives, for random nested types that the checks accept.

`test_unions_with_one_json_form.py` tries each pair of types. Here a union can hold three members, lists, records and other
unions, and it can stand inside them, so a rule that is right for the pairs and wrong for a nested type fails here."""

from __future__ import annotations

import dataclasses
import enum
import random
import types
import uuid
from collections.abc import Callable
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from typing import Any, Final, Literal, NotRequired, TypedDict, Union

import pydantic

import perennial
from perennial import EncodedValue, TaskRunId, TaskRunRef
from perennial.core.client_checks.union_forms import shared_json_forms
from perennial.core.codec import check_wire_type
from wire_values_support import changes

_SEED: Final[int] = 20_261_222
"""Fixed: the test tries the same types at each run, so a failure repeats."""
_TYPES: Final[int] = 2_000
_VALUES_OF_A_TYPE: Final[int] = 4
"""Engine tuning: more types and values find a rarer fault, and the test takes longer. These take about 3 seconds."""
_DEEPEST: Final[int] = 3
"""Engine tuning: the levels of a random type. A third level puts a union inside a container of another union."""


class _Color(enum.Enum):
    RED = 'red'
    FIVE = 5


class _Shade(enum.StrEnum):
    RED = 'red'


class _Count(enum.IntEnum):
    FIVE = 5


class _Price(enum.Enum):
    LOW = Decimal('1234')


class _Corner(enum.Enum):
    TOP = (1, 2)


@dataclasses.dataclass(frozen=True)
class _Point:
    x: int
    at: date | None = None


@dataclasses.dataclass(frozen=True)
class _Circle:
    kind: Literal['circle']
    size: timedelta


@dataclasses.dataclass(frozen=True)
class _Square:
    kind: Literal['square']
    size: Decimal


@dataclasses.dataclass(frozen=True)
class _Page[Item]:
    items: tuple[Item, ...]
    after: _Page[Item] | None = None


@dataclasses.dataclass(frozen=True)
class _Waits(_Page[timedelta]):
    name: str = 'waits'


class _Order(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(frozen=True)
    x: int
    at: date | None = None


class _Note(TypedDict):
    x: int
    note: NotRequired[date]


type _Tree[Leaf] = Leaf | list[_Tree[Leaf]]


def _task_run() -> TaskRunId:
    match TaskRunId.parse('tr_AQEBkvawAABwAIAAAAAAAAChLWLsQw'):
        case perennial.Ok(run):
            return run
        case perennial.Err(refused):
            raise AssertionError(refused)


@dataclasses.dataclass(frozen=True)
class _Case:
    """One type and how to make a value of it. The core allows two records in one union only when a literal tells them
    apart, so `holds_record` keeps a random union to one record."""

    declared: object
    make: Callable[[], object]
    holds_record: bool = False


class _Cases:
    """Random types with random values, the same ones for the same seed."""

    def __init__(self, seed: int) -> None:
        self._dice = random.Random(seed)

    def case(self, depth: int = 0) -> _Case:
        """A random type of at most `_DEEPEST` levels under `depth`."""
        if depth == _DEEPEST or self._dice.random() < 0.3:
            return self._dice.choice((self._scalar, self._scalar, self._text_or_number, self._record))()
        return self._dice.choice((self._sequence, self._mapping, self._page, self._tree, self._union, self._union))(depth + 1)

    # SAFETY: `values` are values of any type of the wire.
    def _one_of(self, *values: object) -> Callable[[], object]:
        return lambda: self._dice.choice(values)

    def _scalar(self) -> _Case:
        """A type whose value is one JSON value, and that a set can hold."""
        run = _task_run()
        one_of = self._one_of
        return self._dice.choice(
            (
                _Case(bool, one_of(True, False)),
                _Case(int, one_of(0, 5, 1234, 10**20)),
                _Case(float, one_of(0.0, 5.0, 1.5)),
                _Case(str, one_of('', 'red', '5', '1234', 'AA==', '2026-01-01', '09:00:00', run.to_text())),
                _Case(bytes, one_of(b'', b'\x00', b'\xd7m\xf8', b'\xdbM\xba\xd3]5')),
                _Case(uuid.UUID, one_of(uuid.UUID(int=1))),
                _Case(datetime, one_of(datetime(2026, 1, 1, tzinfo=timezone.utc))),
                _Case(date, one_of(date(2026, 1, 1), date(2026, 1, 2))),
                _Case(time, one_of(time(9), time(9, tzinfo=timezone.utc))),
                _Case(Decimal, one_of(Decimal(5), Decimal('1234'), Decimal('1.50'), Decimal('20260101'))),
                _Case(timedelta, one_of(timedelta(0), timedelta(microseconds=5))),
                _Case(TaskRunId, one_of(run)),
                _Case(_Color, one_of(*_Color)),
                _Case(_Shade, one_of(*_Shade)),
                _Case(_Count, one_of(*_Count)),
                _Case(_Price, one_of(*_Price)),
            )
        )

    def _text_or_number(self) -> _Case:
        """A type that a set does not hold here, or that has values of more than one kind."""
        one_of = self._one_of
        return self._dice.choice(
            (
                _Case(type(None), one_of(None)),
                _Case(Literal['red', 5, None], one_of('red', 5, None)),
                _Case(Literal[_Color.RED], one_of(_Color.RED)),
                _Case(_Corner, one_of(*_Corner)),
                _Case(EncodedValue, one_of(EncodedValue('5', 1), EncodedValue('{"x":5}', 7))),
                _Case(TaskRunRef[int, int, int], one_of(TaskRunRef[int, int, int](_task_run(), None, None))),
                _Case(Any, one_of(None, 5, 'red', [5], {'x': 5})),
            )
        )

    def _record(self) -> _Case:
        """A record of the program, or the two records that a literal tells apart."""
        one_of = self._one_of
        circle, square = _Circle('circle', timedelta(microseconds=5)), _Square('square', Decimal(5))
        return self._dice.choice(
            (
                _Case(_Point, one_of(_Point(5), _Point(5, date(2026, 1, 1))), holds_record=True),
                _Case(_Order, one_of(_Order(x=5), _Order(x=5, at=date(2026, 1, 1))), holds_record=True),
                _Case(_Note, one_of({'x': 5}, {'x': 5, 'note': date(2026, 1, 1)}), holds_record=True),
                _Case(_Waits, one_of(_Waits(()), _Waits((timedelta(microseconds=5),))), holds_record=True),
                _Case(_Circle | _Square, one_of(circle, square), holds_record=True),
            )
        )

    def _values(self, item: _Case) -> list[object]:
        return [item.make() for _ in range(self._dice.randrange(3))]

    def _sequence(self, depth: int) -> _Case:
        """A list, a tuple of any length, a set, or a tuple of two places."""
        item, other, member = self.case(depth), self.case(depth), self._scalar()
        return self._dice.choice(
            (
                _Case(types.GenericAlias(list, (item.declared,)), lambda: self._values(item)),
                _Case(types.GenericAlias(tuple, (item.declared, ...)), lambda: tuple(self._values(item))),
                _Case(types.GenericAlias(set, (member.declared,)), lambda: set(self._values(member))),
                _Case(types.GenericAlias(tuple, (item.declared, other.declared)), lambda: (item.make(), other.make())),
            )
        )

    def _mapping(self, depth: int) -> _Case:
        item = self.case(depth)
        return _Case(types.GenericAlias(dict, (str, item.declared)), lambda: dict(zip(('x', 'note'), self._values(item))))

    def _page(self, depth: int) -> _Case:
        """A record with a type argument, that can hold itself."""
        item = self.case(depth)

        def make() -> object:
            return _Page(tuple(self._values(item)), self._dice.choice((None, _Page[object](()))))

        return _Case(types.GenericAlias(_Page, (item.declared,)), make, holds_record=True)

    def _tree(self, depth: int) -> _Case:
        """An alias that holds itself: a leaf, or a list of trees."""
        leaf = self.case(depth)
        make = self._dice.choice((leaf.make, lambda: self._values(leaf), lambda: [self._values(leaf)]))
        return _Case(_Tree.__getitem__(leaf.declared), make, holds_record=leaf.holds_record)

    def _union(self, depth: int) -> _Case:
        """A union of two or three members, of which one at most is a record."""
        members = [self.case(depth) for _ in range(self._dice.choice((2, 2, 3)))]
        records = [member for member in members if member.holds_record][:1]
        members = [member for member in members if not member.holds_record] + records
        self._dice.shuffle(members)
        return _Case(
            Union[tuple(member.declared for member in members)],
            lambda: self._dice.choice(members).make(),
            holds_record=bool(records),
        )


def test_a_random_type_that_the_checks_accept_gives_back_each_of_its_values() -> None:
    cases = _Cases(_SEED)
    accepted = 0
    changed: list[str] = []
    for case in (cases.case() for _ in range(_TYPES)):
        assert check_wire_type(case.declared, subject='input') == [], case.declared
        if shared_json_forms(case.declared, subject='input'):
            continue
        accepted += 1
        values = [case.make() for _ in range(_VALUES_OF_A_TYPE)]
        changed.extend(f'{case.declared}: {value!r}' for value in values if changes(value, case.declared))
    assert not changed, '\n'.join(sorted(changed, key=len)[:20])
    assert accepted > _TYPES // 2, accepted
