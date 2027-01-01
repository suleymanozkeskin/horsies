"""The top-level fields of the input of a run, by the names that its JSON form has."""

from __future__ import annotations

import dataclasses
from collections.abc import Collection, Mapping
from typing import TYPE_CHECKING, ClassVar, Protocol, TypeIs, cast

if TYPE_CHECKING:
    from perennial.core.bridge_dict import BridgeDict


class _PydanticModel(Protocol):
    """The part of a pydantic model that `top_level_fields` uses."""

    model_fields: ClassVar[Collection[str]]


def _is_pydantic_instance(val: object) -> TypeIs[_PydanticModel]:
    return not isinstance(val, type) and hasattr(type(val), 'model_fields') and hasattr(type(val), 'model_validate')


@dataclasses.dataclass(frozen=True, slots=True)
class FieldValue:
    """The value of the named top-level field, as the input holds it."""

    value: object


@dataclasses.dataclass(frozen=True, slots=True)
class FieldMissing:
    """The input names its fields, and no field has the name."""


@dataclasses.dataclass(frozen=True, slots=True)
class FieldsNotNamed:
    """The input is no mapping with text keys, no dataclass and no pydantic model: it names no fields."""


type FieldRead = FieldValue | FieldMissing | FieldsNotNamed


# SAFETY: `input_val` is the input of a run, a user value of any type; reads only the named field, by the rules of `top_level_fields`.
def top_level_field(input_val: object, field: str) -> FieldRead:
    """The top-level field `field` of `input_val` by the rules of `top_level_fields`, with no copy of the other fields.
    Pure."""
    if isinstance(input_val, Mapping):
        # SAFETY: the isinstance above makes `input_val` a `Mapping` with unknown key and value types; `object` names them, and the next line checks that every key is a `str`.
        m = cast('Mapping[object, object]', input_val)
        if not all(isinstance(k, str) for k in m):
            return FieldsNotNamed()
        return FieldValue(m[field]) if field in m else FieldMissing()
    if dataclasses.is_dataclass(input_val) and not isinstance(input_val, type):
        if not any(f.name == field for f in dataclasses.fields(input_val)):
            return FieldMissing()
        # kein-slop: ignore[no-dynamic-getattr] -- `field` is the name of a field that `dataclasses.fields` returned
        return FieldValue(getattr(input_val, field))
    if _is_pydantic_instance(input_val):
        if field not in type(input_val).model_fields:
            return FieldMissing()
        # kein-slop: ignore[no-dynamic-getattr] -- `field` is a name that the model declares in `model_fields`
        return FieldValue(getattr(input_val, field))
    return FieldsNotNamed()


# SAFETY: `input_val` is the input of a run, a user value of any type; the checks read fields only from a mapping, a dataclass or a pydantic instance and give `None` for the rest.
def top_level_fields(input_val: object) -> BridgeDict | None:
    """The top-level fields of `input_val`, by name, with their values as they are: of a mapping with text keys, a
    dataclass or a pydantic model. `None` for every other value. Pure."""
    if isinstance(input_val, Mapping):
        # SAFETY: the isinstance above makes `input_val` a `Mapping` with unknown key and value types; `object` names them, and the next line checks that every key is a `str`.
        m = cast('Mapping[object, object]', input_val)
        if all(isinstance(k, str) for k in m):
            return {str(k): v for k, v in m.items()}
        return None
    if dataclasses.is_dataclass(input_val) and not isinstance(input_val, type):
        # kein-slop: ignore[no-dynamic-getattr] -- each field is read by the name that `dataclasses.fields` returned
        return {f.name: getattr(input_val, f.name) for f in dataclasses.fields(input_val)}
    if _is_pydantic_instance(input_val):
        # kein-slop: ignore[no-dynamic-getattr] -- each field is read by the name that the model declares in `model_fields`
        return {name: getattr(input_val, name) for name in type(input_val).model_fields}
    return None
