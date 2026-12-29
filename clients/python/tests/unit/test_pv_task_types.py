# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUnknownParameterType=false
"""The types that a task input and a task result may name, as `create` checks them (`TYPE_CANNOT_CROSS_WIRE`), and
the bounds of a retry policy."""

from __future__ import annotations

import dataclasses
import decimal
import enum
import pathlib
import uuid
from collections.abc import Callable
from datetime import date, datetime, time, timedelta
from typing import Annotated, Any, Generic, Literal, Optional, TypeVar, Union

import pydantic
import pytest

import perennial

import perennial.sets
from tests.flow_support import FlowError, Num

SECONDS = timedelta(seconds=1)
URL = 'postgresql://user:pw@db.example/app'


class Color(enum.Enum):
    RED = 'red'


class Level(enum.IntEnum):
    ONE = 1


class Label(enum.StrEnum):
    A = 'a'


class Model(pydantic.BaseModel):
    x: int


T = TypeVar('T')


class Box(pydantic.BaseModel, Generic[T]):
    value: T


class NestedBox(pydantic.BaseModel, Generic[T]):
    inner: Box[T]


class Node(pydantic.BaseModel):
    value: int
    child: Optional['Node'] = None


@dataclasses.dataclass
class DataNode:
    value: int
    child: Optional['DataNode'] = None


class Left(pydantic.BaseModel):
    right: Optional['Right'] = None


class Right(pydantic.BaseModel):
    left: Optional[Left] = None


class VariantA(pydantic.BaseModel):
    kind: Literal['a'] = 'a'
    x: int


class VariantB(pydantic.BaseModel):
    kind: Literal['b'] = 'b'
    y: str


def _input_task(input_type: object) -> perennial.AnyTask:  # SAFETY: `input_type` is a Python type expression, which the standard library has no type for; the test writes it into the annotations of the body
    async def body(attempt: perennial.AsyncAttempt, value: object) -> perennial.TaskResult[int, FlowError]:
        _ = (attempt, value)
        return perennial.Ok(1)

    body.__annotations__ = {'attempt': perennial.AsyncAttempt, 'value': input_type, 'return': perennial.TaskResult[int, FlowError]}
    return perennial.task(
        'pv_types',
        execution=perennial.Execution.SHARED,
        timeout=5 * SECONDS,
        cancel_grace=SECONDS,
        retry=perennial.Retry.none(),
        retention=perennial.Retention.days(7),
    )(body)


def _result_task(result_type: object) -> perennial.AnyTask:  # SAFETY: `result_type` is a Python type expression, which the standard library has no type for; the test writes it into the annotations of the body
    async def body(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
        _ = (attempt, value)
        return perennial.Ok(1)

    body.__annotations__ = {'attempt': perennial.AsyncAttempt, 'value': Num, 'return': result_type}
    return perennial.task(
        'pv_results',
        execution=perennial.Execution.SHARED,
        timeout=5 * SECONDS,
        cancel_grace=SECONDS,
        retry=perennial.Retry.none(),
        retention=perennial.Retention.days(7),
    )(body)


def _created(task: perennial.AnyTask) -> perennial.Ok[perennial.AsyncPerennial] | perennial.Err[perennial.InvalidConfig]:
    return perennial.AsyncPerennial.create(perennial.Definitions(tasks=(task,)), database=perennial.Database(url=URL))


_ACCEPTED_INPUTS: list[Any] = [
    pytest.param(str, id='str'),
    pytest.param(float, id='float'),
    pytest.param(bool, id='bool'),
    pytest.param(datetime, id='datetime'),
    pytest.param(date, id='date'),
    pytest.param(time, id='time'),
    pytest.param(uuid.UUID, id='uuid'),
    pytest.param(decimal.Decimal, id='decimal'),
    pytest.param(Color, id='enum'),
    pytest.param(Level, id='int-enum'),
    pytest.param(Model, id='model'),
    pytest.param(list[int], id='list-of-int'),
    pytest.param(dict[str, int], id='dict-of-str-to-int'),
    pytest.param(tuple[int, ...], id='variadic-tuple'),
    pytest.param(Optional[Model], id='optional-model'),
    pytest.param(Annotated[int, 'note'], id='annotated'),
    pytest.param(Literal['a', 'b'], id='literal-text'),
    pytest.param(Literal[1, 2], id='literal-int'),
    pytest.param(Literal[Label.A], id='literal-str-enum'),
    pytest.param(int | str, id='int-or-str'),
    pytest.param(int | str | None, id='int-or-str-or-none'),
    pytest.param(int | str | float | bool | None, id='all-primitives'),
    pytest.param(Annotated[Union[VariantA, VariantB], pydantic.Field(discriminator='kind')], id='discriminated-union'),
    pytest.param(Box[str], id='generic-model'),
    pytest.param(NestedBox[int], id='nested-generic-model'),
    pytest.param(Node, id='self-referential-model'),
    pytest.param(DataNode, id='self-referential-dataclass'),
    pytest.param(Left, id='mutually-recursive-models'),
]


@pytest.mark.parametrize('input_type', _ACCEPTED_INPUTS)
def test_an_input_type_that_crosses_the_wire_is_accepted(input_type: object) -> None:  # SAFETY: the parametrized cases are Python type expressions, which the standard library has no type for
    created = _created(_input_task(input_type))
    assert isinstance(created, perennial.Ok), created


_REFUSED_INPUTS: list[Any] = [
    pytest.param(tuple[int, *tuple[bool, ...]], 'Unpack', id='tuple-with-an-unpacked-rest-item'),
    pytest.param(tuple[*tuple[bool, ...], int], 'Unpack', id='tuple-with-an-unpacked-rest-item-in-the-head'),
    pytest.param(list[tuple[int, *tuple[bool, ...]]], 'Unpack', id='list-of-tuples-with-an-unpacked-item'),
    pytest.param(pathlib.Path, 'pathlib', id='path'),
    pytest.param(pathlib.PurePath, 'pathlib', id='pure-path'),
    pytest.param(Callable[[int], int], 'Callable', id='callable'),
    pytest.param(complex, 'complex', id='complex'),
    pytest.param(type[int], 'type[int]', id='type-object'),
    pytest.param(dict[int, str], 'keys must be str', id='dict-with-int-keys'),
]


@pytest.mark.parametrize(('input_type', 'phrase'), _REFUSED_INPUTS)
def test_an_input_type_that_cannot_cross_the_wire_is_refused_naming_the_task_the_field_and_the_type(
    input_type: object, phrase: str  # SAFETY: the parametrized cases are Python type expressions, which the standard library has no type for
) -> None:
    created = _created(_input_task(input_type))
    assert isinstance(created, perennial.Err) and isinstance(created.error, perennial.InvalidConfig), created
    (problem,) = created.error.problems
    assert problem.code is perennial.CheckProblemCode.TYPE_CANNOT_CROSS_WIRE
    assert problem.subject.text == 'task pv_types'
    assert problem.detail.startswith('task pv_types.input: ') and phrase in problem.detail, problem.detail


def test_a_task_that_returns_a_result_of_a_model_and_of_a_list_is_accepted() -> None:
    assert isinstance(_created(_result_task(perennial.TaskResult[Model, FlowError])), perennial.Ok)
    assert isinstance(_created(_result_task(perennial.TaskResult[list[int], FlowError])), perennial.Ok)


def test_a_task_whose_input_is_the_outcome_of_an_upstream_node_is_accepted() -> None:
    assert isinstance(_created(_input_task(perennial.sets.NodeOutcome[Model, FlowError])), perennial.Ok)


# --- the bounds of a retry policy ----------------------------------------------------------------------------------


def _retrying_task(retry: perennial.Retry) -> perennial.AnyTask:
    @perennial.task(
        'pv_retry',
        execution=perennial.Execution.SHARED,
        timeout=5 * SECONDS,
        cancel_grace=SECONDS,
        retry=retry,
        retention=perennial.Retention.days(7),
    )
    async def body(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, FlowError]:
        _ = attempt
        return perennial.Ok(value.n)

    return body


@pytest.mark.parametrize('attempts', [2, 32_767])
def test_a_retry_policy_of_the_least_and_the_greatest_number_of_attempts_is_accepted(attempts: int) -> None:
    retry = perennial.Retry.fixed(max_attempts=attempts, delay=SECONDS, on=(FlowError,))
    assert isinstance(_created(_retrying_task(retry)), perennial.Ok)


@pytest.mark.parametrize('attempts', [32_768, 40_000, 1, 0, -5])
def test_a_retry_policy_outside_2_to_32767_attempts_is_refused_at_create(attempts: int) -> None:
    """The core refuses the count as declared, once (`VALUE_OUT_OF_BOUND`): the client passes it as given, never
    coerced to a count of retries that the core would accept."""
    retry = perennial.Retry.fixed(max_attempts=attempts, delay=SECONDS, on=(FlowError,))
    created = _created(_retrying_task(retry))
    assert isinstance(created, perennial.Err) and isinstance(created.error, perennial.InvalidConfig), created
    problems = [(problem.code, problem.subject.text) for problem in created.error.problems]
    assert problems == [(perennial.CheckProblemCode.VALUE_OUT_OF_BOUND, 'task pv_retry')], problems
    assert created.error.problems[0].detail == f'`max_attempts` is {attempts}; the bound is 2..=32767'
