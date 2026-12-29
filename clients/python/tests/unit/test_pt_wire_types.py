# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The check of a wire type at the definition of a task: types that hold themselves, types that are shared, and a
`ClassVar` of a record."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import ClassVar, Optional

import pydantic
import pytest

import perennial
from perennial.core.codec import check_wire_type
from tests.codec_support import decode_bytes, encode_value


@dataclass(frozen=True)
class _Tree:
    value: int
    left: Optional[_Tree] = None
    right: Optional[_Tree] = None


@dataclass(frozen=True)
class _Shared:
    n: int


@dataclass(frozen=True)
class _Holder:
    first: _Shared
    second: _Shared
    maybe: _Shared | None = None


class _Chain(pydantic.BaseModel):
    n: int
    parent: Optional[_Chain] = None


@pytest.mark.parametrize(
    'wire_type',
    [_Tree, list[_Tree], dict[str, _Tree], _Holder, _Chain, _Shared | _Tree],
    ids=['recursive_record', 'list_of_recursive', 'dict_of_recursive', 'shared_member', 'recursive_model', 'union'],
)
def test_a_type_that_holds_itself_or_uses_one_record_twice_passes_the_check_of_the_wire_type(wire_type: object) -> None:  # SAFETY: the parametrized cases are Python type expressions, which the standard library has no type for
    assert check_wire_type(wire_type, subject='task t.input') == []


def test_a_recursive_value_is_written_and_read_back_equal() -> None:
    tree = _Tree(1, _Tree(2, None, _Tree(3)), None)
    assert decode_bytes(encode_value(tree), _Tree) == tree
    chain = _Chain(n=1, parent=_Chain(n=2))
    assert decode_bytes(encode_value(chain), _Chain) == chain


# --- a ClassVar is no field of the record --------------------------------------------------------------------------


@dataclass(frozen=True)
class _WithClassVar:
    n: int
    kind: ClassVar[str] = 'x'
    registry: ClassVar[dict[str, int]] = {}


class _ModelWithClassVar(pydantic.BaseModel):
    n: int
    kind: ClassVar[str] = 'x'


def test_a_class_var_is_not_written_and_not_read() -> None:
    assert encode_value(_WithClassVar(1)) == b'{"n":1}'
    assert decode_bytes(b'{"n":1}', _WithClassVar) == _WithClassVar(1)
    assert encode_value(_ModelWithClassVar(n=1)) == b'{"n":1}'


@pytest.mark.parametrize('wire_type', [_WithClassVar, _ModelWithClassVar], ids=['dataclass', 'model'])
def test_a_class_var_does_not_stop_a_type_from_passing_the_check_of_the_wire_type(wire_type: object) -> None:  # SAFETY: the parametrized cases are Python type expressions, which the standard library has no type for
    assert check_wire_type(wire_type, subject='task t.input') == []


def test_a_task_whose_input_record_has_a_class_var_is_a_valid_definition() -> None:
    @perennial.task(
        'pt_class_var',
        execution=perennial.Execution.SHARED,
        timeout=timedelta(seconds=5),
        cancel_grace=timedelta(seconds=1),
        retry=perennial.Retry.none(),
        retention=perennial.Retention.days(1),
    )
    async def task(attempt: perennial.AsyncAttempt, value: _WithClassVar) -> perennial.TaskResult[int]:
        return perennial.Ok(value.n)

    created = perennial.AsyncPerennial.create(
        perennial.Definitions(tasks=(task,)), database=perennial.Database(url='postgresql://u@h/d')
    )
    assert isinstance(created, perennial.Ok), created
