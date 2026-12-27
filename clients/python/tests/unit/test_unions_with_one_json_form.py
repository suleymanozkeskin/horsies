"""`UNION_MEMBERS_SHARE_JSON_FORM`: check refuses exactly the unions in which a value of one member reads back as another
value."""

from __future__ import annotations

import dataclasses
import enum
import functools
import types
import uuid
from collections.abc import Mapping, Sequence
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from typing import Any, Final, Literal, NotRequired, TypedDict, Union, get_origin

import pydantic
import pytest

import perennial
from perennial import DurableRunRef, EncodedValue, GraphRunRef, TaskRunId, TaskRunRef, WorkflowRunId
from perennial.core.client_checks.union_forms import shared_json_forms
from perennial.core.codec import decode_bytes
from wire_values_support import changes, encoded


class _Color(enum.Enum):
    RED = 'red'


class _Shade(enum.StrEnum):
    RED = 'red'


class _Count(enum.IntEnum):
    FIVE = 5


class _Step(enum.Enum):
    FIVE = 5


class _Ratio(enum.Enum):
    WHOLE = 5.0


class _Price(enum.Enum):
    LOW = Decimal('1234')


class _Corner(enum.Enum):
    TOP = (1, 2)


@dataclasses.dataclass(frozen=True)
class _Point:
    x: int


@dataclasses.dataclass(frozen=True)
class _Delay:
    x: timedelta


class _Model(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(frozen=True)
    x: int


class _Named(TypedDict):
    x: int


class _Noted(TypedDict):
    x: int
    note: NotRequired[date]


@dataclasses.dataclass(frozen=True)
class _Page[Item]:
    items: tuple[Item, ...]


def _id[Id, Refusal](parsed: perennial.Ok[Id] | perennial.Err[Refusal]) -> Id:
    assert isinstance(parsed, perennial.Ok), parsed
    return parsed.value


_MICROSECONDS: Final[timedelta] = timedelta(microseconds=5)
_TASK_RUN: Final[TaskRunId] = _id(TaskRunId.parse('tr_AQEBkvawAABwAIAAAAAAAAChLWLsQw'))
_WORKFLOW_RUN: Final[WorkflowRunId] = _id(WorkflowRunId.parse('wr_AQIBkvawAABwAIAAAAAAAACxeCZl8A'))
_TASK_REF: Final[TaskRunRef[int, int, int]] = TaskRunRef(_TASK_RUN, 'red', None)
_TASK_REF_WITH_NO_NAME: Final[TaskRunRef[int, int, int]] = TaskRunRef(_TASK_RUN, None, None)
_DURABLE_REF: Final[DurableRunRef[int, int, int]] = DurableRunRef(_WORKFLOW_RUN, 'red', 5, None)
_DURABLE_REF_WITH_NO_NAME: Final[DurableRunRef[int, int, int]] = DurableRunRef(_WORKFLOW_RUN, None, None, None)
_GRAPH_REF: Final[GraphRunRef[int, int]] = GraphRunRef(_WORKFLOW_RUN, 'red', 5, None)
_GRAPH_REF_WITH_NO_NAME: Final[GraphRunRef[int, int]] = GraphRunRef(_WORKFLOW_RUN, None, None, None)

# SAFETY: the keys are Python type expressions, which the standard library has no type for, and the values are values of these types.
_VALUES: Final[Mapping[object, Sequence[object]]] = types.MappingProxyType[object, Sequence[object]]({
    type(None): [None],
    bool: [True, False],
    int: [0, 5, 10**20],
    float: [0.0, 1.5, 5.0, 1e22],
    str: ['', 'text', '5'],
    bytes: [b'', b'\x00', b'\x01\x02', b'\xd7m\xf8', b'\xdbM\xba\xd3]5'],
    uuid.UUID: [uuid.UUID(int=1), uuid.UUID('12345678-9012-3456-7890-123456789012')],
    datetime: [datetime(2026, 1, 1, tzinfo=timezone.utc)],
    date: [date(2026, 1, 1)],
    time: [time(9), time(9, 30, tzinfo=timezone.utc)],
    Decimal: [Decimal(5), Decimal('1234'), Decimal('1.50'), Decimal('20260101'), Decimal('1E+3'), Decimal('12345678901234567890123456789012')],
    timedelta: [timedelta(0), _MICROSECONDS],
    TaskRunId: [_TASK_RUN],
    WorkflowRunId: [_WORKFLOW_RUN],
    TaskRunRef[int, int, int]: [_TASK_REF, _TASK_REF_WITH_NO_NAME],
    DurableRunRef[int, int, int]: [_DURABLE_REF, _DURABLE_REF_WITH_NO_NAME],
    GraphRunRef[int, int]: [_GRAPH_REF, _GRAPH_REF_WITH_NO_NAME],
    EncodedValue: [EncodedValue('{"a":[1]}', 9)],
    _Color: [_Color.RED],
    _Shade: [_Shade.RED],
    _Count: [_Count.FIVE],
    _Step: [_Step.FIVE],
    _Ratio: [_Ratio.WHOLE],
    _Price: [_Price.LOW],
    Literal['red', 5]: ['red', 5],
    Literal[_Color.RED]: [_Color.RED],
    Literal[b'\xd7m\xf8']: [b'\xd7m\xf8'],
    list[int]: [list[int](), [5], [1, 2]],
    list[str]: [list[str](), ['red'], ['2026-01-01']],
    list[timedelta]: [[_MICROSECONDS]],
    list[_Shade]: [[_Shade.RED]],
    list[_Point]: [[_Point(5)]],
    list[_Delay]: [[_Delay(_MICROSECONDS)]],
    set[int]: [set[int](), {5}, {1, 2}],
    frozenset[int]: [frozenset[int](), frozenset({5})],
    tuple[int, ...]: [(), (5,), (1, 2)],
    tuple[int, int]: [(1, 2), (2, 1)],
    tuple[str, int]: [('red', 5)],
    tuple[timedelta, int]: [(_MICROSECONDS, 5)],
    dict[str, int]: [dict[str, int](), {'x': 5}, {'other': 5}],
    dict[str, str]: [{'x': 'red'}, {'note': '2026-01-01'}],
    dict[str, timedelta]: [{'x': _MICROSECONDS}],
    dict[str, int | date]: [{'x': 5, 'note': date(2026, 1, 1)}],
    dict[str, int | str]: [{'x': 5, 'note': '2026-01-01'}],
    dict[str, list[int]]: [{'items': [5]}],
    dict[str, str | None]: [{'x': None}],
    _Point: [_Point(5)],
    _Delay: [_Delay(_MICROSECONDS)],
    _Model: [_Model(x=5)],
    _Named: [{'x': 5}],
    _Noted: [{'x': 5}, {'x': 5, 'note': date(2026, 1, 1)}],
    _Page[int]: [_Page((5,)), _Page[int](())],
    _Page[timedelta]: [_Page((_MICROSECONDS,))],
    Any: [None, [None], {'a': [1]}],
})
"""Types of the wire, each with some of its values."""


@functools.cache
# SAFETY: `declared` is a key of `_VALUES`, and the values are values of that type.
def _values_of(declared: object) -> Sequence[object]:
    """The values of the type in `_VALUES`, and each value that it has for the JSON form of a value of another type."""
    values = list(_VALUES[declared])
    for others in _VALUES.values():
        for other in others:
            written = encoded(other)
            read = decode_bytes(written, declared)
            if isinstance(read, perennial.Ok) and encoded(read.value) == written:
                values.append(read.value)
    return values


# SAFETY: `declared` is a Python type expression, which the standard library has no type for.
def _name(declared: object) -> str:
    return declared.__name__ if isinstance(declared, type) and not isinstance(declared, types.GenericAlias) else str(declared)


# SAFETY: `declared` is a Python type expression, which the standard library has no type for.
def _is_record(declared: object) -> bool:
    return (get_origin(declared) or declared) in (_Point, _Delay, _Model, _Named, _Noted, _Page)


@pytest.mark.parametrize('left', list(_VALUES), ids=_name)
# SAFETY: `left` is a Python type expression, which the standard library has no type for.
def test_check_refuses_exactly_the_unions_of_two_types_that_change_a_value(left: object) -> None:
    wrong: list[str] = []
    values_of_left = _values_of(left)
    for right in _VALUES:
        if left == right or (_is_record(left) and _is_record(right)) or {left, right} == {EncodedValue, type(None)}:
            # One object that fits two records is a finding of the core. A null beside an `EncodedValue` is `None`.
            continue
        declared = Union[left, right]
        changed = [value for value in (*values_of_left, *_values_of(right)) if changes(value, declared)]
        findings = shared_json_forms(declared, subject='input')
        if bool(changed) is not bool(findings):
            wrong.append(f'{_name(left)} | {_name(right)}: changes {changed}, finds {[found.detail for found in findings]}')
    assert not wrong, '\n'.join(wrong)


# --- one member of a union that the pairs above do not have


class _Unset(enum.Enum):
    NOTHING = None


class _Late(perennial.Error, code='UNION_FORM_LATE'):
    by: int


class _Early(perennial.Error, code='UNION_FORM_EARLY'):
    by: int


@dataclasses.dataclass(frozen=True)
class _After:
    after: int | timedelta


@dataclasses.dataclass(frozen=True)
class _Tree:
    children: list[_Tree]
    value: int


@dataclasses.dataclass(frozen=True)
class _Box:
    child: _Boxes


type _Boxes = int | _Box
type _Dicts = int | dict[str, _Dicts]
type _Texts = str | list[_Texts]
type _Numbers = int | list[_Numbers]


@pytest.mark.parametrize(
    'declared',
    [
        pytest.param(perennial.ChangeToken | str, id='a token of the core before a text'),
        pytest.param(str | perennial.PageCursor, id='a text before a token of the core'),
        pytest.param(_Unset | None, id='an enum member that is null beside None'),
        pytest.param(Literal[_Color.RED, 'red'], id='two values of one literal'),
        pytest.param(_After, id='a union in a field'),
        pytest.param(list[bytes | str], id='a union in a list'),
        pytest.param(dict[str, timedelta | int], id='a union in a dict'),
        pytest.param(tuple[int, set[int] | list[int]], id='a union in a place of a tuple'),
        pytest.param(_Page[timedelta | int], id='a union as the type argument of a record'),
        pytest.param(_Corner | tuple[int, ...], id='an enum member that is a tuple beside a tuple'),
        pytest.param(list[_Boxes] | list[_Dicts], id='two types that hold themselves, and share a form one level down'),
        pytest.param(dict[str, EncodedValue] | dict[str, None], id='any JSON value and a null in two dicts'),
        pytest.param(list[EncodedValue | None] | list[EncodedValue], id='a null that is None in one of two lists only'),
    ],
)
def test_a_union_that_changes_a_value_is_found_in_every_place(declared: object) -> None:  # SAFETY: each case gives a Python type expression, which the standard library has no type for
    assert shared_json_forms(declared, subject='input') != []


@pytest.mark.parametrize(
    'declared',
    [
        pytest.param(perennial.ChangeToken | perennial.PageCursor, id='two tokens of the core'),
        pytest.param(_Late | _Early, id='two declared errors: the code tells them apart'),
        pytest.param(EncodedValue | None, id='any JSON value or none: a null is None'),
        pytest.param(list[EncodedValue | None] | list[None], id='a null that is None in both of two lists'),
        pytest.param(_Tree | None, id='a record that holds itself'),
        pytest.param(list[_Texts] | list[_Numbers], id='two types that hold themselves, with no form for two values'),
        pytest.param(perennial.ChangeToken | bytes, id='a token of the core beside bytes'),
    ],
)
def test_a_union_whose_members_have_forms_of_their_own_is_accepted(declared: object) -> None:  # SAFETY: each case gives a Python type expression, which the standard library has no type for
    assert shared_json_forms(declared, subject='input') == []


def test_the_finding_names_the_place_the_two_members_and_a_value_that_changes() -> None:
    (found,) = shared_json_forms(_After, subject='input')
    assert found.place == 'input.after'
    assert found.detail == (
        'a union cannot tell its members `timedelta` and `int` apart: the value of `timedelta` that is written as 5 reads '
        'back as 5'
    )


def test_the_finding_names_an_encoded_value_beside_none_as_the_program_writes_it() -> None:
    (found,) = shared_json_forms(EncodedValue | None | timedelta, subject='input')
    assert (found.writer, found.other) == ('timedelta', 'EncodedValue')


@pytest.mark.parametrize(
    ('declared', 'written', 'read'),
    [
        pytest.param(list[int] | set[int], '[]', '[]', id='two containers'),
        pytest.param(_Point | dict[str, int], '{"x": 5}', '_Point(x=5)', id='a record and a dict'),
        pytest.param(tuple[_Delay, int] | tuple[_Point, int], '[{"x": 5}, 5]', '(_Delay(x=datetime.timedelta(microseconds=5)), 5)', id='records in a tuple'),
        pytest.param(EncodedValue | int, '5', "EncodedValue(text='5', size_bytes=1)", id='any JSON value'),
        pytest.param(
            list[EncodedValue | None] | list[Literal[None, 'red']], '["red"]', "[EncodedValue(text='\"red\"', size_bytes=5)]", id='any JSON value beside None'
        ),
        pytest.param(_Corner | list[int], '[1, 2]', '<_Corner.TOP: (1, 2)>', id='an enum member that is a tuple'),
    ],
)
def test_the_finding_shows_the_value_as_python_shows_it(declared: object, written: str, read: str) -> None:  # SAFETY: each case gives a Python type expression, which the standard library has no type for
    (found,) = shared_json_forms(declared, subject='input')
    assert (found.written, found.read) == (written, read)


def test_the_check_makes_no_record_of_the_program() -> None:
    made: list[str] = []

    @dataclasses.dataclass(frozen=True)
    class Rate:
        code: str

        def __post_init__(self) -> None:
            made.append(self.code)

    class Order(pydantic.BaseModel):
        code: str

        def model_post_init(self, context: object, /) -> None:  # SAFETY: pydantic gives the validation context, of any type; the test reads none
            made.append(self.code)

    found = [shared_json_forms(record | dict[str, str], subject='input') for record in (Rate, Order)]
    assert [len(findings) for findings in found] == [1, 1]
    assert made == []


def test_check_refuses_the_union_and_names_its_place_and_its_members() -> None:
    @perennial.task('union_form_task', execution=perennial.Execution.SHARED, timeout=timedelta(seconds=1))
    async def body(attempt: perennial.AsyncAttempt, value: _After) -> perennial.TaskResult[int]:
        _ = (attempt, value)
        return perennial.Ok(1)

    checked = perennial.check(perennial.Definitions(tasks=(body,)))
    assert isinstance(checked, perennial.Err), checked
    (problem,) = checked.error.problems
    assert problem.code is perennial.CheckProblemCode.UNION_MEMBERS_SHARE_JSON_FORM
    assert 'input.after' in problem.detail and '`timedelta` and `int`' in problem.detail
