"""``runs_user_code``: whether the validation or the dump of a type can run
task code. Plain types do not; a hook of the type, or a node that the library
does not know, does."""

from __future__ import annotations

import dataclasses
import datetime
import decimal
import enum
import uuid
from typing import Annotated, Any, Literal, Optional

import pytest
from pydantic import (
    BaseModel,
    Discriminator,
    JsonValue,
    Tag,
    computed_field,
    field_serializer,
    field_validator,
)

from horsies.core.codec.typed import runs_user_code

pytestmark = [pytest.mark.unit]


class Row(BaseModel):
    text: str
    count: int
    ratio: float


class Stamped(BaseModel):
    at: datetime.datetime
    amount: decimal.Decimal
    key: uuid.UUID


class Validated(BaseModel):
    text: str

    @field_validator('text')
    @classmethod
    def keep(cls, value: str) -> str:
        return value


class Computed(BaseModel):
    count: int

    @computed_field  # type: ignore[prop-decorator]
    @property
    def double(self) -> int:
        return self.count * 2


class Serialized(BaseModel):
    count: int

    @field_serializer('count')
    def write(self, value: int) -> int:
        return value


class AfterInit(BaseModel):
    count: int

    def model_post_init(self, context: Any, /) -> None:
        return None


class Colour(enum.Enum):
    RED = 'red'


@dataclasses.dataclass
class Plain:
    count: int
    at: datetime.datetime


@dataclasses.dataclass
class PostInit:
    count: int

    def __post_init__(self) -> None:
        return None


class Cat(BaseModel):
    kind: Literal['cat']


class Dog(BaseModel):
    kind: Literal['dog']


class FieldNamedLikeAKey(BaseModel):
    """Field names that equal the keys of a schema node are not nodes."""

    type: int
    serialization: str = 'x'
    default: int = 1


def _pick(value: Any) -> str:
    return 'cat'


@pytest.mark.parametrize(
    'declared',
    [
        pytest.param(str, id='str'),
        pytest.param(bytes, id='bytes'),
        pytest.param(Row, id='model-of-plain-fields'),
        pytest.param(list[Row], id='list-of-models'),
        pytest.param(list[Optional[Row]], id='list-of-optional-models'),
        pytest.param(dict[str, int], id='dict'),
        pytest.param(tuple[int, ...], id='tuple'),
        pytest.param(int | str, id='scalar-union'),
        pytest.param(Literal['a', 'b'], id='literal'),
        pytest.param(Stamped, id='datetime-decimal-uuid-fields'),
        pytest.param(Plain, id='dataclass-of-plain-fields'),
        pytest.param(FieldNamedLikeAKey, id='fields-named-like-schema-keys'),
        pytest.param(Annotated[str, 'a note'], id='annotated-str'),
        pytest.param(Annotated[Cat | Dog, Discriminator('kind')], id='tagged-union'),
    ],
)
def test_a_type_with_library_nodes_only_runs_no_user_code(declared: Any) -> None:
    assert runs_user_code(declared) is False


@pytest.mark.parametrize(
    'declared',
    [
        pytest.param(Validated, id='field-validator'),
        pytest.param(list[Validated], id='field-validator-in-a-list'),
        pytest.param(Computed, id='computed-field'),
        pytest.param(Serialized, id='field-serializer'),
        pytest.param(AfterInit, id='model-post-init'),
        pytest.param(PostInit, id='dataclass-post-init'),
        pytest.param(JsonValue, id='json-value-any-node'),
        pytest.param(Colour, id='enum-may-define-missing'),
        pytest.param(
            Annotated[
                Annotated[Cat, Tag('cat')] | Annotated[Dog, Tag('dog')],
                Discriminator(_pick),
            ],
            id='callable-discriminator',
        ),
    ],
)
def test_a_type_with_a_hook_or_an_unknown_node_runs_user_code(declared: Any) -> None:
    assert runs_user_code(declared) is True


def test_the_answer_is_the_same_on_a_second_call() -> None:
    assert runs_user_code(Row) is runs_user_code(Row) is False
    assert runs_user_code(Validated) is runs_user_code(Validated) is True


def test_an_unhashable_annotation_is_read_without_the_cache() -> None:
    assert runs_user_code(Annotated[str, ['not hashable']]) is False
