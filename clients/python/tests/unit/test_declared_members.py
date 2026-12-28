"""The checked encoding refuses a `TypedDict` key that the declared type does not name, with its path from the root, in
every place that a declared type holds a value: a key, a record field, a list, a tuple, a mapping value and a union."""

from __future__ import annotations

import datetime
from dataclasses import dataclass
from typing import NotRequired, TypedDict, cast

import pydantic
import pytest

import perennial
from perennial.core.codec_failures import MemberNotInType, NoUnionBranch
from perennial.core.declared_members import encode_as_declared
from perennial.core.wire_sends import build_send_task_call


class Ticket(TypedDict):
    seat: int
    note: NotRequired[str]


@dataclass(frozen=True)
class Booking:
    main: Ticket
    others: list[Ticket]


class BookingModel(pydantic.BaseModel):
    main: Ticket


@pytest.mark.parametrize(
    ('value', 'declared', 'path'),
    [
        pytest.param({'seat': 1, 'extra': 2}, Ticket, '[entry 1]', id='key'),
        pytest.param(Booking(cast('Ticket', {'seat': 1, 'x': 2}), []), Booking, 'main[entry 1]', id='dataclass-field'),  # SAFETY: the raw mapping carries an undeclared key; the dataclass constructor does not check its fields at runtime
        pytest.param(Booking({'seat': 1}, [cast('Ticket', {'seat': 1}), cast('Ticket', {'seat': 2, 'x': 3})]), Booking, 'others[1][entry 1]', id='list-in-record'),  # SAFETY: the raw mappings carry an undeclared key; the dataclass constructor does not check its fields at runtime
        pytest.param(BookingModel.model_construct(main={'seat': 1, 'x': 2}), BookingModel, 'main[entry 1]', id='pydantic-field'),
        pytest.param([{'seat': 1, 'x': 2}], list[Ticket], '[0][entry 1]', id='list'),
        pytest.param(({'seat': 1}, {'seat': 1, 'x': 2}), tuple[Ticket, Ticket], '[1][entry 1]', id='tuple'),
        pytest.param({'a': {'seat': 1, 'x': 2}}, dict[str, Ticket], '[entry 0][entry 1]', id='mapping-value'),
        pytest.param({'seat': 1, 'x': 2}, Ticket | None, '[entry 1]', id='optional'),
    ],
)
def test_the_first_key_that_the_type_does_not_name_is_found_with_its_place(value: object, declared: object, path: str) -> None:  # SAFETY: the parametrized cases give a user value of any type and the declared type expression
    refused = encode_as_declared(value, declared)
    assert refused == perennial.Err(MemberNotInType(path)), refused


@pytest.mark.parametrize(
    ('value', 'declared'),
    [
        pytest.param({'seat': 1}, Ticket, id='required-only'),
        pytest.param({'seat': 1, 'note': 'n'}, Ticket, id='not-required-given'),
        pytest.param({'anything': 1}, dict[str, int], id='plain-mapping'),
        pytest.param({'anything': 1}, object, id='no-declared-type'),
    ],
)
def test_a_value_that_the_type_names_completely_has_no_undeclared_key(value: object, declared: object) -> None:  # SAFETY: the parametrized cases give a user value of any type and the declared type expression
    assert isinstance(encode_as_declared(value, declared), perennial.Ok)


def test_a_union_of_two_typed_dicts_accepts_a_value_that_one_of_them_names_completely() -> None:
    class Other(TypedDict):
        x: int

    assert isinstance(encode_as_declared({'x': 1}, Ticket | Other), perennial.Ok)
    refused = encode_as_declared({'seat': 1, 'y': 1}, Ticket | Other)
    assert isinstance(refused, perennial.Err) and isinstance(refused.error, NoUnionBranch), refused
    assert '[entry 1]: the member is not named by its type' in refused.error.message


def test_a_send_builder_refuses_a_typed_dict_key_that_the_task_input_type_does_not_name() -> None:
    @perennial.task(
        'declared_members_task',
        execution=perennial.Execution.SHARED,
        timeout=datetime.timedelta(seconds=10),
        cancel_grace=datetime.timedelta(seconds=1),
        retry=perennial.Retry.none(),
        retention=perennial.Retention.days(1),
    )
    async def take(attempt: perennial.AsyncAttempt, ticket: Ticket) -> perennial.TaskResult[int]:
        _ = attempt
        return perennial.Ok(ticket['seat'])

    refused = build_send_task_call(
        take, {'seat': 1, 'x': 2}, key=None, start_by=None, delay=None, priority=None, retention=None, queue=None
    )
    assert isinstance(refused, perennial.InvalidCall)
    assert refused.code is perennial.InvalidCallCode.INPUT_REFUSED
    assert '[entry 1]: the member is not named by its type' in refused.detail
