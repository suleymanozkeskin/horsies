"""`RECORD_UNION_MEMBERS_OVERLAP`: check refuses a union of records whose members a decoder cannot tell apart; a
required literal field with different values keeps them apart."""

from __future__ import annotations

import dataclasses
import enum
from datetime import timedelta
from typing import Literal, NotRequired, TypedDict

import pydantic

import horsies

import horsies.sets

_URL = 'postgresql://user:pw@db.example/app'
_SECONDS = timedelta(seconds=1)


class _Fail(horsies.Error, code='UNION_CHECK'):
    pass


class _PackFailed(horsies.Error, code='UNION_PACK_FAILED'):
    order_id: str


class _ApprovalExpired(horsies.Error, code='UNION_APPROVAL_EXPIRED'):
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


def _task(input_type: object) -> horsies.AnyTask:  # SAFETY: `input_type` is a Python type expression, which the standard library has no type for; the test writes it into the annotations of the body
    async def body(attempt: horsies.AsyncAttempt, value: object) -> horsies.TaskResult[int, _Fail]:
        _ = (attempt, value)
        return horsies.Ok(1)

    body.__annotations__ = {'attempt': horsies.AsyncAttempt, 'value': input_type, 'return': horsies.TaskResult[int, _Fail]}
    return horsies.task(
        'union_overlap',
        execution=horsies.Execution.SHARED,
        timeout=5 * _SECONDS,
        cancel_grace=_SECONDS,
        retry=horsies.Retry.none(),
        retention=horsies.Retention.days(7),
    )(body)


def _create(input_type: object) -> horsies.Ok[horsies.AsyncHorsies] | horsies.Err[horsies.InvalidConfig]:  # SAFETY: `input_type` is a Python type expression, which the standard library has no type for
    return horsies.AsyncHorsies.create(horsies.Definitions(tasks=(_task(input_type),)), database=horsies.Database(url=_URL))


def test_a_union_of_two_overlapping_records_is_refused_at_create_with_their_subject_and_names() -> None:
    created = _create(_Left | _Right)
    assert isinstance(created, horsies.Err) and isinstance(created.error, horsies.InvalidConfig), created
    (problem,) = created.error.problems
    assert problem.code is horsies.CheckProblemCode.RECORD_UNION_MEMBERS_OVERLAP
    assert problem.subject.text == 'task union_overlap'
    assert 'input' in problem.detail
    assert '_Left' in problem.detail and '_Right' in problem.detail


def test_check_refuses_the_same_overlapping_union_through_the_definitions_check() -> None:
    checked = horsies.check(horsies.Definitions(tasks=(_task(_Left | _Right),)))
    assert isinstance(checked, horsies.Err), checked
    assert checked.error.problems[0].code is horsies.CheckProblemCode.RECORD_UNION_MEMBERS_OVERLAP


def test_a_union_whose_members_have_different_required_fields_is_accepted() -> None:
    assert isinstance(_create(_WorkOut | _RunSummary), horsies.Ok)


def test_a_union_of_records_with_a_required_literal_field_of_different_values_is_accepted() -> None:
    assert isinstance(_create(_TagA | _TagB), horsies.Ok)


def test_an_enum_member_and_its_text_in_a_literal_field_do_not_tell_two_records_apart() -> None:
    # Both records are written as `{"kind": "red", "x": 1}`.
    checked = horsies.check(horsies.Definitions(tasks=(_task(_TagOfAnEnum | _TagOfAText),)))
    assert isinstance(checked, horsies.Err), checked
    assert [problem.code for problem in checked.error.problems] == [horsies.CheckProblemCode.RECORD_UNION_MEMBERS_OVERLAP]


def test_a_member_that_a_typed_dict_can_leave_out_does_not_tell_two_records_apart() -> None:
    checked = horsies.check(horsies.Definitions(tasks=(_task(_WithNote | _Bare),)))
    assert isinstance(checked, horsies.Err), checked
    assert [problem.code for problem in checked.error.problems] == [horsies.CheckProblemCode.RECORD_UNION_MEMBERS_OVERLAP]


def test_a_union_of_two_pydantic_models_that_accept_the_same_fields_is_refused() -> None:
    created = _create(_ModelA | _ModelB)
    assert isinstance(created, horsies.Err) and isinstance(created.error, horsies.InvalidConfig), created
    assert created.error.problems[0].code is horsies.CheckProblemCode.RECORD_UNION_MEMBERS_OVERLAP


def test_a_nested_union_in_a_list_names_its_location() -> None:
    created = _create(list[_Left | _Right])
    assert isinstance(created, horsies.Err) and isinstance(created.error, horsies.InvalidConfig), created
    (problem,) = created.error.problems
    assert problem.code is horsies.CheckProblemCode.RECORD_UNION_MEMBERS_OVERLAP
    assert 'input[]' in problem.detail


def test_a_union_of_declared_errors_with_the_same_fields_is_no_record_union() -> None:
    # The decoder selects a declared error by its code, so the `E` of a node outcome may hold errors of one shape.
    outcomes = tuple[horsies.sets.NodeOutcome[int, _PackFailed | _ApprovalExpired], ...]
    assert isinstance(_create(outcomes), horsies.Ok)
