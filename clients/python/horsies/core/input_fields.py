"""The top-level fields of the input of a run, by the names that its JSON form has."""

from __future__ import annotations

import dataclasses
from collections.abc import Collection, Mapping
from typing import TYPE_CHECKING, ClassVar, Final, Protocol, TypeIs, cast

if TYPE_CHECKING:
    from horsies.core.bridge_dict import BridgeDict


class _PydanticModel(Protocol):
    """The part of a pydantic model that `top_level_fields` uses."""

    model_fields: ClassVar[Collection[str]]


def _is_pydantic_instance(val: object) -> TypeIs[_PydanticModel]:
    return not isinstance(val, type) and hasattr(type(val), 'model_fields') and hasattr(type(val), 'model_validate')


class _MissingField:
    __slots__ = ()


MISSING_FIELD: Final[_MissingField] = _MissingField()


# SAFETY: `input_val` is the input of a run, a user value of any type; reads only the named field from a mapping, dataclass or pydantic instance without copying all fields.
def top_level_field(input_val: object, field: str) -> tuple[bool, object]:
    """Read a single top-level field of `input_val` without copying all fields.

    Returns `(True, value)` when `input_val` is a mapping with text keys, a dataclass or a pydantic model and has
    `field`; `(True, MISSING_FIELD)` when it is one of those forms and lacks `field`; `(False, None)` otherwise. Pure."""
    if isinstance(input_val, Mapping):
        # SAFETY: the isinstance above makes `input_val` a `Mapping` with unknown key and value types.
        m = cast('Mapping[object, object]', input_val)
        if not all(isinstance(k, str) for k in m):
            return False, None
        return (True, m[field]) if field in m else (True, MISSING_FIELD)
    if dataclasses.is_dataclass(input_val) and not isinstance(input_val, type):
        # SAFETY: `dataclasses.is_dataclass` guarantees `__dataclass_fields__` on the class.
        dc_fields = cast('Mapping[str, object]', getattr(type(input_val), '__dataclass_fields__', {}))
        if field not in dc_fields:
            return True, MISSING_FIELD
        # kein-slop: ignore[no-dynamic-getattr] -- `field` is verified in `__dataclass_fields__` above
        return True, getattr(input_val, field)
    if _is_pydantic_instance(input_val):
        if field not in type(input_val).model_fields:
            return True, MISSING_FIELD
        # kein-slop: ignore[no-dynamic-getattr] -- `field` is verified in `model_fields` above
        return True, getattr(input_val, field)
    return False, None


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
