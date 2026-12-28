"""`RECORD_UNION_MEMBERS_OVERLAP`: check refuses a union of records whose members a decoder cannot tell apart; a
required literal field with different values keeps them apart."""

from __future__ import annotations

import dataclasses
import enum
from datetime import timedelta
from typing import Literal, NotRequired, TypedDict

import pydantic

import perennial

import perennial.sets

_URL = 'postgresql://user:pw@db.example/app'
_SECONDS = timedelta(seconds=1)


class _Fail(perennial.Error, code='UNION_CHECK'):
    pass


class _PackFailed(perennial.Error, code='UNION_PACK_FAILED'):
    order_id: str


class _ApprovalExpired(perennial.Error, code='UNION_APPROVAL_EXPIRED'):
    order_id: str


@dataclasses.dataclass(frozen=True)
class _Left:
    path: str


@dataclasses.dataclass(frozen=True)
class _Right:
    path: str


@dataclasses.dataclass(frozen=True)
class _WorkOut:
    path: str


@dataclasses.dataclass(frozen=True)
class _RunSummary:
    path: str
    entries: tuple[str, ...]


@dataclasses.dataclass(frozen=True)
class _TagA:
    kind: Literal['a']
    x: int


@dataclasses.dataclass(frozen=True)
class _TagB:
    kind: Literal['b']
    x: int


class _Color(enum.Enum):
    RED = 'red'


@dataclasses.dataclass(frozen=True)
class _TagOfAnEnum:
    kind: Literal[_Color.RED]
    x: int


@dataclasses.dataclass(frozen=True)
class _TagOfAText:
    kind: Literal['red']
    x: int


class _WithNote(TypedDict):
    x: int
    note: NotRequired[str]


class _Bare(TypedDict):
    x: int


class _ModelA(pydantic.BaseModel):
    x: int


class _ModelB(pydantic.BaseModel):
    x: int


def _task(input_type: object) -> perennial.AnyTask:  # SAFETY: `input_type` is a Python type expression, which the standard library has no type for; the test writes it into the annotations of the body
    async def body(attempt: perennial.AsyncAttempt, value: object) -> perennial.TaskResult[int, _Fail]:
        _ = (attempt, value)
        return perennial.Ok(1)

    body.__annotations__ = {'attempt': perennial.AsyncAttempt, 'value': input_type, 'return': perennial.TaskResult[int, _Fail]}
    return perennial.task(
        'union_overlap',
        execution=perennial.Execution.SHARED,
        timeout=5 * _SECONDS,
        cancel_grace=_SECONDS,
        retry=perennial.Retry.none(),
        retention=perennial.Retention.days(7),
    )(body)


def _create(input_type: object) -> perennial.Ok[perennial.AsyncPerennial] | perennial.Err[perennial.InvalidConfig]:  # SAFETY: `input_type` is a Python type expression, which the standard library has no type for
    return perennial.AsyncPerennial.create(perennial.Definitions(tasks=(_task(input_type),)), database=perennial.Database(url=_URL))


def test_a_union_of_two_overlapping_records_is_refused_at_create_with_their_subject_and_names() -> None:
    created = _create(_Left | _Right)
    assert isinstance(created, perennial.Err) and isinstance(created.error, perennial.InvalidConfig), created
    (problem,) = created.error.problems
    assert problem.code is perennial.CheckProblemCode.RECORD_UNION_MEMBERS_OVERLAP
    assert problem.subject.text == 'task union_overlap'
    assert 'input' in problem.detail
    assert '_Left' in problem.detail and '_Right' in problem.detail


def test_check_refuses_the_same_overlapping_union_through_the_definitions_check() -> None:
    checked = perennial.check(perennial.Definitions(tasks=(_task(_Left | _Right),)))
    assert isinstance(checked, perennial.Err), checked
    assert checked.error.problems[0].code is perennial.CheckProblemCode.RECORD_UNION_MEMBERS_OVERLAP


def test_a_union_whose_members_have_different_required_fields_is_accepted() -> None:
    assert isinstance(_create(_WorkOut | _RunSummary), perennial.Ok)


def test_a_union_of_records_with_a_required_literal_field_of_different_values_is_accepted() -> None:
    assert isinstance(_create(_TagA | _TagB), perennial.Ok)


def test_an_enum_member_and_its_text_in_a_literal_field_do_not_tell_two_records_apart() -> None:
    # Both records are written as `{"kind": "red", "x": 1}`.
    checked = perennial.check(perennial.Definitions(tasks=(_task(_TagOfAnEnum | _TagOfAText),)))
    assert isinstance(checked, perennial.Err), checked
    assert [problem.code for problem in checked.error.problems] == [perennial.CheckProblemCode.RECORD_UNION_MEMBERS_OVERLAP]


def test_a_member_that_a_typed_dict_can_leave_out_does_not_tell_two_records_apart() -> None:
    checked = perennial.check(perennial.Definitions(tasks=(_task(_WithNote | _Bare),)))
    assert isinstance(checked, perennial.Err), checked
    assert [problem.code for problem in checked.error.problems] == [perennial.CheckProblemCode.RECORD_UNION_MEMBERS_OVERLAP]


def test_a_union_of_two_pydantic_models_that_accept_the_same_fields_is_refused() -> None:
    created = _create(_ModelA | _ModelB)
    assert isinstance(created, perennial.Err) and isinstance(created.error, perennial.InvalidConfig), created
    assert created.error.problems[0].code is perennial.CheckProblemCode.RECORD_UNION_MEMBERS_OVERLAP


def test_a_nested_union_in_a_list_names_its_location() -> None:
    created = _create(list[_Left | _Right])
    assert isinstance(created, perennial.Err) and isinstance(created.error, perennial.InvalidConfig), created
    (problem,) = created.error.problems
    assert problem.code is perennial.CheckProblemCode.RECORD_UNION_MEMBERS_OVERLAP
    assert 'input[]' in problem.detail


def test_a_union_of_declared_errors_with_the_same_fields_is_no_record_union() -> None:
    # The decoder selects a declared error by its code, so the `E` of a node outcome may hold errors of one shape.
    outcomes = tuple[perennial.sets.NodeOutcome[int, _PackFailed | _ApprovalExpired], ...]
    assert isinstance(_create(outcomes), perennial.Ok)
