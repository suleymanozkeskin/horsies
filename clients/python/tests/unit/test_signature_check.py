"""Unit tests for horsies.core.codec.signature_check.

Covers the strict signature validator per design-doc §2:

- Per-allowed-type acceptance.
- Per-rejected-type rejection (Any, object, bare containers, bytes, set,
  TypedDict, TypeVar, Path, Callable, ...).
- Result[OkT, TaskError] return enforcement + custom-err rejection.
- TaskOutcome[OkT, TaskError] args_from parameters.
- BaseModel / dataclass recursive field walk; INTERNAL_CODEC_TYPES exempt.
- JsonValue position rules (boundary vs. generic-parameter).
- Discriminated union acceptance via Annotated[..., Field(discriminator=...)].
- *args / **kwargs rejection.
- Error message shape: task name, position, banned, fix, docs URL.
"""

from __future__ import annotations

import dataclasses
import datetime
import decimal
import enum
import functools
import pathlib
import uuid
from typing import (
    Annotated,
    Any,
    Callable,
    Generic,
    Literal,
    Optional,
    TypeAlias,
    TypeVar,
    TypedDict,
    Union,
)

import pytest
import pydantic.dataclasses
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    TypeAdapter,
    ValidationError,
    computed_field,
)

from horsies.core.codec.json_value import JsonValue
from horsies.core.codec.signature_check import (
    INTERNAL_CODEC_TYPES,
    SignatureValidationError,
    check_task_signature,
)
from horsies.core.models.outcome import Failed, Succeeded, TaskOutcome
from horsies.core.models.tasks import TaskError
from horsies.core.models.workflow.context import (
    SubWorkflowSummary,
    WorkflowContext,
    WorkflowMetadata,
)
from horsies.core.types.result import Err, Ok, Result


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


class _User(BaseModel):
    name: str
    age: int


@dataclasses.dataclass
class _Order:
    order_id: str
    total: float


class _Text(str, enum.Enum):
    A = 'a'


class _Color(enum.Enum):
    RED = 'red'
    GREEN = 'green'


class _Status(enum.IntEnum):
    ACTIVE = 1
    INACTIVE = 0


class _TupleValued(enum.Enum):
    A = (1, 2)


class _MixedScalarValued(enum.Enum):
    NAME = 'name'
    COUNT = 3
    RATIO = 1.5
    NOTHING = None


class _NaNValued(enum.Enum):
    WEIRD = float('nan')


class _InfValued(enum.Enum):
    HUGE = float('inf')
    TINY = float('-inf')


class _FiniteFloatValued(enum.Enum):
    HALF = 0.5


class _Cat(BaseModel):
    kind: Literal['cat'] = 'cat'
    name: str


class _Dog(BaseModel):
    kind: Literal['dog'] = 'dog'
    name: str


_Pet: TypeAlias = Annotated[Union[_Cat, _Dog], Field(discriminator='kind')]


# `from __future__ import annotations` makes annotations string-lazy;
# `get_type_hints` evaluates them in module globalns. TypeVars and TypedDicts
# referenced from a test function MUST live at module scope to be resolvable.
_UnboundedTV = TypeVar('_UnboundedTV')
_BoundedTV = TypeVar('_BoundedTV', bound=BaseModel)


class _UserTypedDict(TypedDict):
    name: str


def _check(fn: Callable[..., Any], *, task_name: str = 'test_task') -> None:
    """Thin wrapper to reduce per-test boilerplate."""
    check_task_signature(fn, task_name=task_name)


# ---------------------------------------------------------------------------
# Allowed: primitives, datetime, UUID, Decimal, Enum
# ---------------------------------------------------------------------------


class TestAllowedScalars:
    def test_str_param(self) -> None:
        def f(*, x: str) -> Result[int, TaskError]: ...
        _check(f)

    def test_int_param(self) -> None:
        def f(*, x: int) -> Result[int, TaskError]: ...
        _check(f)

    def test_float_param(self) -> None:
        def f(*, x: float) -> Result[int, TaskError]: ...
        _check(f)

    def test_bool_param(self) -> None:
        def f(*, x: bool) -> Result[int, TaskError]: ...
        _check(f)

    def test_datetime_param(self) -> None:
        def f(*, x: datetime.datetime) -> Result[int, TaskError]: ...
        _check(f)

    def test_date_param(self) -> None:
        def f(*, x: datetime.date) -> Result[int, TaskError]: ...
        _check(f)

    def test_time_param(self) -> None:
        def f(*, x: datetime.time) -> Result[int, TaskError]: ...
        _check(f)

    def test_uuid_param(self) -> None:
        def f(*, x: uuid.UUID) -> Result[int, TaskError]: ...
        _check(f)

    def test_decimal_param(self) -> None:
        def f(*, x: decimal.Decimal) -> Result[int, TaskError]: ...
        _check(f)

    def test_enum_param(self) -> None:
        def f(*, x: _Color) -> Result[int, TaskError]: ...
        _check(f)

    def test_intenum_param(self) -> None:
        def f(*, x: _Status) -> Result[int, TaskError]: ...
        _check(f)

    def test_enum_with_non_scalar_value_rejected(self) -> None:
        """Enum member values must round-trip by value.

        A tuple value encodes to a list (mode='json' coercion) and then
        fails enum-by-value decode on the consumer — the validator must
        reject it at registration instead.
        """
        def f(*, x: _TupleValued) -> Result[int, TaskError]: ...
        with pytest.raises(
            SignatureValidationError, match='JSON-native scalars'
        ):
            _check(f)

    def test_enum_with_mixed_scalar_values_allowed(self) -> None:
        def f(*, x: _MixedScalarValued) -> Result[int, TaskError]: ...
        _check(f)

    def test_enum_with_nan_value_rejected(self) -> None:
        """NaN is not JSON-native: it encodes to None on the wire, so the
        consumer can never reconstruct the member by value."""
        def f(*, x: _NaNValued) -> Result[int, TaskError]: ...
        with pytest.raises(
            SignatureValidationError, match='JSON-native scalars'
        ):
            _check(f)

    def test_enum_with_infinity_values_rejected(self) -> None:
        def f(*, x: _InfValued) -> Result[int, TaskError]: ...
        with pytest.raises(
            SignatureValidationError, match='JSON-native scalars'
        ):
            _check(f)

    def test_enum_with_finite_float_value_allowed(self) -> None:
        def f(*, x: _FiniteFloatValued) -> Result[int, TaskError]: ...
        _check(f)


# ---------------------------------------------------------------------------
# Allowed: BaseModel, dataclass, generic containers
# ---------------------------------------------------------------------------


class TestAllowedStructured:
    def test_basemodel_param(self) -> None:
        def f(*, u: _User) -> Result[int, TaskError]: ...
        _check(f)

    def test_dataclass_param(self) -> None:
        def f(*, o: _Order) -> Result[int, TaskError]: ...
        _check(f)

    def test_list_of_primitive(self) -> None:
        def f(*, xs: list[int]) -> Result[int, TaskError]: ...
        _check(f)

    def test_dict_str_primitive(self) -> None:
        def f(*, d: dict[str, int]) -> Result[int, TaskError]: ...
        _check(f)

    def test_tuple_variadic(self) -> None:
        def f(*, t: tuple[int, ...]) -> Result[int, TaskError]: ...
        _check(f)

    def test_tuple_fixed_shape(self) -> None:
        def f(*, t: tuple[int, str, bool]) -> Result[int, TaskError]: ...
        _check(f)

    def test_nested_containers(self) -> None:
        def f(*, xs: list[dict[str, list[int]]]) -> Result[int, TaskError]: ...
        _check(f)


# ---------------------------------------------------------------------------
# Allowed: Optional, Annotated, Literal
# ---------------------------------------------------------------------------


class TestAllowedOptionalAnnotatedLiteral:
    def test_optional_primitive(self) -> None:
        def f(*, x: Optional[int]) -> Result[int, TaskError]: ...
        _check(f)

    def test_pipe_none(self) -> None:
        def f(*, x: int | None) -> Result[int, TaskError]: ...
        _check(f)

    def test_optional_model(self) -> None:
        def f(*, u: Optional[_User]) -> Result[int, TaskError]: ...
        _check(f)

    def test_annotated_passthrough(self) -> None:
        def f(*, x: Annotated[int, 'positive']) -> Result[int, TaskError]: ...
        _check(f)

    def test_literal_primitive(self) -> None:
        def f(*, x: Literal['a', 'b', 'c']) -> Result[int, TaskError]: ...
        _check(f)

    def test_literal_int(self) -> None:
        def f(*, x: Literal[1, 2, 3]) -> Result[int, TaskError]: ...
        _check(f)

    def test_literal_with_a_str_enum(self) -> None:
        def f(*, x: Literal[_Text.A]) -> Result[int, TaskError]: ...
        _check(f)

    def test_literal_with_a_plain_enum_is_refused(self) -> None:
        def f(*, x: Literal[_Color.RED, _Color.GREEN]) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError, match='Literal'):
            _check(f)


# ---------------------------------------------------------------------------
# Allowed: primitive unions, discriminated unions
# ---------------------------------------------------------------------------


class TestAllowedUnions:
    def test_int_or_str(self) -> None:
        def f(*, x: int | str) -> Result[int, TaskError]: ...
        _check(f)

    def test_int_or_str_or_none(self) -> None:
        def f(*, x: int | str | None) -> Result[int, TaskError]: ...
        _check(f)

    def test_all_primitives_union(self) -> None:
        def f(*, x: bool | int | float | str) -> Result[int, TaskError]: ...
        _check(f)

    def test_discriminated_union(self) -> None:
        def f(*, p: _Pet) -> Result[int, TaskError]: ...
        _check(f)


# ---------------------------------------------------------------------------
# Allowed: Result ok-slot recursion, JsonValue at boundary
# ---------------------------------------------------------------------------


class TestAllowedReturnAndJsonValue:
    def test_return_with_model_ok(self) -> None:
        def f() -> Result[_User, TaskError]: ...
        _check(f)

    def test_return_with_list_ok(self) -> None:
        def f() -> Result[list[int], TaskError]: ...
        _check(f)

    def test_return_with_jsonvalue_ok(self) -> None:
        def f() -> Result[JsonValue, TaskError]: ...
        _check(f)

    def test_return_with_dict_jsonvalue_ok(self) -> None:
        def f() -> Result[dict[str, JsonValue], TaskError]: ...
        _check(f)

    def test_return_with_list_jsonvalue_ok(self) -> None:
        def f() -> Result[list[JsonValue], TaskError]: ...
        _check(f)

    def test_jsonvalue_param(self) -> None:
        def f(*, payload: JsonValue) -> Result[int, TaskError]: ...
        _check(f)

    def test_jsonvalue_in_dict_param(self) -> None:
        def f(*, d: dict[str, JsonValue]) -> Result[int, TaskError]: ...
        _check(f)

    def test_outcome_as_kwarg(self) -> None:
        # Common workflow pattern: downstream consumes upstream's TaskOutcome.
        def f(*, upstream: TaskOutcome[_User, TaskError]) -> Result[int, TaskError]: ...
        _check(f)


# ---------------------------------------------------------------------------
# Allowed: internal types as params
# ---------------------------------------------------------------------------


class TestInternalTypesExempt:
    def test_workflow_context_param(self) -> None:
        def f(*, ctx: WorkflowContext) -> Result[int, TaskError]: ...
        _check(f)

    def test_workflow_meta_param(self) -> None:
        def f(*, meta: WorkflowMetadata) -> Result[int, TaskError]: ...
        _check(f)

    def test_internal_codec_types_contains_expected(self) -> None:
        assert TaskError in INTERNAL_CODEC_TYPES
        assert WorkflowContext in INTERNAL_CODEC_TYPES
        assert WorkflowMetadata in INTERNAL_CODEC_TYPES
        assert SubWorkflowSummary in INTERNAL_CODEC_TYPES

    def test_internal_codec_types_does_not_contain_result_or_outcome(self) -> None:
        # Result (Ok / Err) and TaskOutcome (Succeeded / Failed) are
        # structural codec primitives, NOT in INTERNAL_CODEC_TYPES.
        assert Ok not in INTERNAL_CODEC_TYPES
        assert Err not in INTERNAL_CODEC_TYPES
        assert Succeeded not in INTERNAL_CODEC_TYPES
        assert Failed not in INTERNAL_CODEC_TYPES


# ---------------------------------------------------------------------------
# Rejected: Any, object, bare containers, smuggled Any
# ---------------------------------------------------------------------------


class TestRejectedAnyObject:
    def test_any_param_rejected(self) -> None:
        def f(*, x: Any) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError, match='banned type `Any`'):
            _check(f)

    def test_object_param_rejected(self) -> None:
        def f(*, x: object) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError, match='banned type `object`'):
            _check(f)

    def test_any_in_return_ok_slot_rejected(self) -> None:
        def f() -> Result[Any, TaskError]: ...
        with pytest.raises(SignatureValidationError, match='banned type `Any`'):
            _check(f)

    def test_dict_str_any_rejected(self) -> None:
        def f(*, d: dict[str, Any]) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError, match='banned type `Any`'):
            _check(f)

    def test_list_any_rejected(self) -> None:
        def f(*, xs: list[Any]) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError, match='banned type `Any`'):
            _check(f)

    def test_result_dict_str_any_rejected(self) -> None:
        def f() -> Result[dict[str, Any], TaskError]: ...
        with pytest.raises(SignatureValidationError, match='banned type `Any`'):
            _check(f)


class TestRejectedBareContainers:
    def test_bare_dict_rejected(self) -> None:
        def f(*, d: dict) -> Result[int, TaskError]: ...  # pyright: ignore[reportMissingTypeArgument, reportUnknownParameterType]
        with pytest.raises(SignatureValidationError, match='bare dict'):
            _check(f)  # pyright: ignore[reportUnknownArgumentType]

    def test_bare_list_rejected(self) -> None:
        def f(*, xs: list) -> Result[int, TaskError]: ...  # pyright: ignore[reportMissingTypeArgument, reportUnknownParameterType]
        with pytest.raises(SignatureValidationError, match='bare list'):
            _check(f)  # pyright: ignore[reportUnknownArgumentType]

    def test_bare_tuple_rejected(self) -> None:
        def f(*, t: tuple) -> Result[int, TaskError]: ...  # pyright: ignore[reportMissingTypeArgument, reportUnknownParameterType]
        with pytest.raises(SignatureValidationError, match='bare tuple'):
            _check(f)  # pyright: ignore[reportUnknownArgumentType]

    def test_tuple_rest_item_rejected(self) -> None:
        def f(*, t: tuple[int, *tuple[bool, ...]]) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError, match='unpacked item') as info:
            _check(f, task_name='rest_task')
        message = str(info.value)
        assert 'rest_task' in message
        assert 't' in info.value.detail.headline
        assert 'tuple[T, ...]' in info.value.detail.fix

    def test_tuple_rest_item_in_head_rejected(self) -> None:
        def f(*, t: tuple[*tuple[bool, ...], int]) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError, match='unpacked item'):
            _check(f)

    def test_tuple_rest_item_nested_in_list_rejected(self) -> None:
        def f(*, t: list[tuple[int, *tuple[bool, ...]]]) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError, match='unpacked item'):
            _check(f)

    def test_pydantic_stores_rest_item_nested(self) -> None:
        """The reason for the refusal: pydantic reads this annotation as a nested tuple."""
        adapter = TypeAdapter(tuple[int, *tuple[bool, ...]])
        assert adapter.dump_python((1, (True, False)), mode='json') == [1, [True, False]]  # pyright: ignore[reportArgumentType]  # the nested value is the form this test pins
        with pytest.raises(ValidationError):
            adapter.validate_python([1, True, False])

    def test_dict_nonstr_key_rejected(self) -> None:
        def f(*, d: dict[int, str]) -> Result[int, TaskError]: ...
        with pytest.raises(
            SignatureValidationError,
            match='dict key type must be str',
        ):
            _check(f)


# ---------------------------------------------------------------------------
# Rejected: bytes, set, frozenset, Path, TypedDict, TypeVar, Callable
# ---------------------------------------------------------------------------


class TestRejectedExoticTypes:
    def test_bytes_rejected(self) -> None:
        def f(*, x: bytes) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError, match='bytes'):
            _check(f)

    def test_set_rejected(self) -> None:
        def f(*, xs: set[int]) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError, match='set'):
            _check(f)

    def test_frozenset_rejected(self) -> None:
        def f(*, xs: frozenset[int]) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError, match='frozenset'):
            _check(f)

    def test_path_rejected(self) -> None:
        def f(*, p: pathlib.Path) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError, match='filesystem-local'):
            _check(f)

    def test_purepath_rejected(self) -> None:
        def f(*, p: pathlib.PurePath) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError, match='filesystem-local'):
            _check(f)

    def test_typeddict_rejected(self) -> None:
        def f(*, u: _UserTypedDict) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError, match='TypedDict'):
            _check(f)

    def test_unbounded_typevar_rejected(self) -> None:
        def f(*, x: _UnboundedTV) -> Result[int, TaskError]: ...  # pyright: ignore[reportInvalidTypeVarUse]
        with pytest.raises(SignatureValidationError, match='TypeVar'):
            _check(f)

    def test_bounded_typevar_rejected(self) -> None:
        def f(*, x: _BoundedTV) -> Result[int, TaskError]: ...  # pyright: ignore[reportInvalidTypeVarUse]
        with pytest.raises(SignatureValidationError, match='TypeVar'):
            _check(f)

    def test_callable_rejected(self) -> None:
        def f(*, cb: Callable[[int], int]) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError, match='Callable'):
            _check(f)

    def test_bare_basemodel_rejected(self) -> None:
        def f(*, m: BaseModel) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError, match='bare'):
            _check(f)


# ---------------------------------------------------------------------------
# Rejected: union shapes
# ---------------------------------------------------------------------------


class TestRejectedUnions:
    def test_bare_model_union_rejected(self) -> None:
        def f(*, p: _Cat | _Dog) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError, match='discriminator'):
            _check(f)

    def test_mixed_union_model_int_rejected(self) -> None:
        def f(*, x: _User | int) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError, match='discriminator'):
            _check(f)

    def test_mixed_primitive_with_datetime_rejected(self) -> None:
        def f(*, x: datetime.datetime | str) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError):
            _check(f)


# ---------------------------------------------------------------------------
# Rejected: Result return shape
# ---------------------------------------------------------------------------


class TestRejectedReturnShape:
    def test_non_result_return_rejected(self) -> None:
        def f() -> int: ...
        with pytest.raises(
            SignatureValidationError,
            match='return type must be Result',
        ):
            _check(f)

    def test_result_wrong_err_type_rejected(self) -> None:
        def f() -> Result[int, ValueError]: ...
        with pytest.raises(
            SignatureValidationError,
            match='error parameter must be TaskError',
        ):
            _check(f)

    def test_result_with_object_err_type_rejected(self) -> None:
        def f() -> Result[int, Exception]: ...
        with pytest.raises(SignatureValidationError):
            _check(f)


# ---------------------------------------------------------------------------
# Variadics with concrete element types are accepted; element type is walked.
# ---------------------------------------------------------------------------


class TestVariadics:
    # Variadics are rejected for v1: positional args have no wire support
    # (kwargs-only is the documented usage), and `**kwargs` defeats
    # producer-side signature binding. Earlier phase 1c relaxation is
    # reverted.

    def test_var_positional_rejected_even_when_typed(self) -> None:
        def f(*values: int) -> Result[int, TaskError]: ...
        with pytest.raises(
            SignatureValidationError,
            match=r'\*args \(VAR_POSITIONAL\)',
        ):
            _check(f)

    def test_var_keyword_rejected_even_when_typed(self) -> None:
        def f(**values: int) -> Result[int, TaskError]: ...
        with pytest.raises(
            SignatureValidationError,
            match=r'\*\*kwargs \(VAR_KEYWORD\)',
        ):
            _check(f)

    def test_var_positional_untyped_rejected(self) -> None:
        def f(*args) -> Result[int, TaskError]: ...  # pyright: ignore[reportUnknownParameterType, reportMissingParameterType]
        with pytest.raises(SignatureValidationError):
            _check(f)  # pyright: ignore[reportUnknownArgumentType]

    def test_var_keyword_untyped_rejected(self) -> None:
        def f(**kw) -> Result[int, TaskError]: ...  # pyright: ignore[reportUnknownParameterType, reportMissingParameterType]
        with pytest.raises(SignatureValidationError):
            _check(f)  # pyright: ignore[reportUnknownArgumentType]

    def test_positional_only_rejected(self) -> None:
        # `def f(x, /)` is positional-only; strict-serde rejects positional
        # args at every producer, so a positional-only param would
        # register cleanly but could never be invoked via the queue's
        # kwargs-only path. Reject at registration to fail loudly.
        def f(x: int, /) -> Result[int, TaskError]: ...
        with pytest.raises(
            SignatureValidationError,
            match='positional-only',
        ):
            _check(f)

    def test_positional_only_mixed_with_keyword_rejected(self) -> None:
        def f(x: int, /, y: int) -> Result[int, TaskError]: ...
        with pytest.raises(
            SignatureValidationError,
            match='positional-only',
        ):
            _check(f)


class TestKeywordOnly:
    # Task params must be keyword-only. A positionally-bindable parameter
    # (plain `def f(x)`) registers cleanly but lets callers pass it
    # positionally, which strict-serde rejects at send time — moving the
    # failure from the call site's type checker to runtime. Reject at
    # registration so the mistake cannot be written.

    def test_positional_or_keyword_rejected(self) -> None:
        def f(x: int) -> Result[int, TaskError]: ...
        with pytest.raises(
            SignatureValidationError,
            match='keyword-only',
        ):
            _check(f)

    def test_keyword_only_accepted(self) -> None:
        def f(*, x: int) -> Result[int, TaskError]: ...
        _check(f)

    def test_no_arg_task_accepted(self) -> None:
        def f() -> Result[int, TaskError]: ...
        _check(f)

    def test_first_positional_among_keyword_only_rejected(self) -> None:
        # One plain param ahead of keyword-only params still fails: every
        # param must be keyword-only, and the validator stops at the first.
        def f(x: int, *, y: int) -> Result[int, TaskError]: ...
        with pytest.raises(
            SignatureValidationError,
            match='keyword-only',
        ):
            _check(f)

    def test_fix_message_names_the_star_syntax(self) -> None:
        def f(x: int) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError, match=r'\*,'):
            _check(f)


# ---------------------------------------------------------------------------
# BaseModel/dataclass recursive walk catches smuggled Any
# ---------------------------------------------------------------------------


class _ModelWithAnyField(BaseModel):
    name: str
    payload: Any


@dataclasses.dataclass
class _DataclassWithAnyField:
    name: str
    payload: Any


class _ModelWithDictAnyField(BaseModel):
    metadata: dict[str, Any]


class TestRecursiveFieldWalk:
    def test_basemodel_field_with_any_rejected(self) -> None:
        def f(*, m: _ModelWithAnyField) -> Result[int, TaskError]: ...
        with pytest.raises(
            SignatureValidationError,
            match="BaseModel field '_ModelWithAnyField.payload'",
        ):
            _check(f)

    def test_dataclass_field_with_any_rejected(self) -> None:
        def f(*, m: _DataclassWithAnyField) -> Result[int, TaskError]: ...
        with pytest.raises(
            SignatureValidationError,
            match="dataclass field '_DataclassWithAnyField.payload'",
        ):
            _check(f)

    def test_basemodel_field_dict_str_any_rejected(self) -> None:
        def f(*, m: _ModelWithDictAnyField) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError, match='Any'):
            _check(f)

    def test_taskerror_walk_skipped(self) -> None:
        # TaskError has `data: Optional[Any]` etc. — only safe because it's
        # exempt. If the walk weren't skipped, this would fail.
        def f(*, err: TaskError) -> Result[int, TaskError]: ...
        _check(f)

    def test_workflow_context_walk_skipped(self) -> None:
        def f(*, ctx: WorkflowContext) -> Result[int, TaskError]: ...
        _check(f)


# ---------------------------------------------------------------------------
# JsonValue position rules
# ---------------------------------------------------------------------------


_T = TypeVar('_T')


class _UserContainer(BaseModel, Generic[_T]):
    payload: _T


class TestJsonValuePositions:
    def test_jsonvalue_as_user_generic_param_rejected(self) -> None:
        # Direct path: Pydantic 2.13+ preserves the `TypeAliasType`
        # identity in `__pydantic_generic_metadata__.args`, so the
        # generic-arg walker sees `JsonValue` and rejects via the
        # "JsonValue may not appear as a generic parameter of a user
        # type" branch in `_classify`.
        def f(*, c: _UserContainer[JsonValue]) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError):
            _check(f)

    def test_resolved_jsonvalue_alias_still_rejected_in_generic_position(self) -> None:
        # Defense-in-depth: if a future Pydantic minor resolves the
        # `TypeAliasType` to its underlying union before stashing in
        # `__pydantic_generic_metadata__.args`, `_classify` would receive
        # `None | bool | int | float | str | list[JsonValue] | dict[str,
        # JsonValue]` at non-boundary position. The union descent in
        # `_classify_union` still rejects (the union has non-primitive
        # members — `list[...]` and `dict[...]` — so it's classified as
        # a mixed union). Exercise that path directly so a regression
        # surfaces even if Pydantic changes generic-arg resolution.
        from horsies.core.codec.signature_check import (  # noqa: PLC0415
            _RejectedError,  # pyright: ignore[reportPrivateUsage]
            _classify,  # pyright: ignore[reportPrivateUsage]
        )

        resolved = JsonValue.__value__  # the union form
        with pytest.raises(_RejectedError):
            _classify(resolved, json_value_allowed_position=False)


# ---------------------------------------------------------------------------
# Fully-parameterized generic BaseModel — design §4 says allowed
# ---------------------------------------------------------------------------


class _Box(BaseModel, Generic[_T]):
    value: _T


class _NestedBox(BaseModel, Generic[_T]):
    inner: list[_T]


class TestGenericBaseModelParameterized:
    def test_box_int_accepted(self) -> None:
        # The earlier walk used `typing.get_type_hints(Box)`, which
        # returns `{'value': ~T}` (unresolved) and falsely rejected
        # `Box[int]` as a banned TypeVar. The walk now uses
        # `model_fields[name].annotation`, which Pydantic substitutes
        # to the concrete `int`.
        def f(*, b: _Box[int]) -> Result[int, TaskError]: ...
        _check(f)

    def test_box_str_accepted(self) -> None:
        def f(*, b: _Box[str]) -> Result[int, TaskError]: ...
        _check(f)

    def test_nested_generic_accepted(self) -> None:
        def f(*, b: _NestedBox[int]) -> Result[int, TaskError]: ...
        _check(f)

    def test_generic_substitution_with_any_still_rejected(self) -> None:
        # Substituting `Any` at the generic-arg position must still fail —
        # the generic-arg loop classifies each substitution at
        # `json_value_allowed_position=False` and the Any check fires.
        def f(*, b: _Box[Any]) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError, match='Any'):
            _check(f)


# ---------------------------------------------------------------------------
# Recursive / self-referential models — must not blow the stack
# ---------------------------------------------------------------------------


class _RecursiveNode(BaseModel):
    value: int
    child: Optional['_RecursiveNode'] = None


_RecursiveNode.model_rebuild()


@dataclasses.dataclass
class _RecursiveDC:
    value: int
    child: Optional['_RecursiveDC'] = None


class _MutualA(BaseModel):
    name: str
    other: Optional['_MutualB'] = None


class _MutualB(BaseModel):
    name: str
    back: Optional[_MutualA] = None


_MutualA.model_rebuild()
_MutualB.model_rebuild()


class TestRecursiveModels:
    def test_self_referential_basemodel_does_not_recursion_error(self) -> None:
        # Without cycle detection in `_walk_model_fields`, the validator
        # walked Node -> child(Node) -> child(Node) ... and surfaced a
        # raw RecursionError at @app.task time (not even a
        # SignatureValidationError, since the task_decorator only catches
        # the latter).
        def f(*, n: _RecursiveNode) -> Result[int, TaskError]: ...
        _check(f)

    def test_self_referential_dataclass_does_not_recursion_error(self) -> None:
        def f(*, d: _RecursiveDC) -> Result[int, TaskError]: ...
        _check(f)

    def test_mutually_recursive_basemodels(self) -> None:
        def f(*, a: _MutualA) -> Result[int, TaskError]: ...
        _check(f)


# ---------------------------------------------------------------------------
# Error message shape
# ---------------------------------------------------------------------------


class TestErrorMessageShape:
    def test_error_names_task_position_banned_fix_docs(self) -> None:
        def f(*, x: Any) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError) as exc_info:
            check_task_signature(f, task_name='my_task')
        msg = str(exc_info.value)
        assert "task 'my_task'" in msg
        assert "parameter 'x'" in msg
        assert 'banned type `Any`' in msg
        assert 'Fix:' in msg
        assert 'See:' in msg
        assert 'internals/serialization/' in msg

    def test_error_for_return_names_return_position(self) -> None:
        def f() -> Result[Any, TaskError]: ...
        with pytest.raises(SignatureValidationError) as exc_info:
            check_task_signature(f, task_name='my_task')
        assert 'return' in str(exc_info.value).lower()

    def test_error_for_banned_var_positional_names_param(self) -> None:
        # `*args` now rejected at the variadic check before the element-type
        # check is reached; the error names the variadic position.
        def f(*args: Any) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError) as exc_info:
            check_task_signature(f, task_name='my_task')
        assert "parameter '*args'" in str(exc_info.value)


# ---------------------------------------------------------------------------
# Missing annotations — handled by existing checks, NOT this validator
# ---------------------------------------------------------------------------


class TestMissingAnnotations:
    def test_missing_param_annotation_rejected(self) -> None:
        # Strict validator rejects missing annotations directly. (There is
        # no existing `TASK_PARAM_NO_TYPE` check in errors.py; the only
        # adjacent code, HRS-100 TASK_NO_RETURN_TYPE, handles return only.)
        def f(*, x) -> Result[int, TaskError]: ...  # pyright: ignore[reportUnknownParameterType, reportMissingParameterType]
        with pytest.raises(
            SignatureValidationError,
            match='parameter has no type annotation',
        ):
            _check(f)  # pyright: ignore[reportUnknownArgumentType]

    def test_missing_return_annotation_skipped(self) -> None:
        # Return-type-missing is the documented responsibility of HRS-100
        # (TASK_NO_RETURN_TYPE) raised by `create_task_wrapper`; the strict
        # validator skips this case to keep the error taxonomy clean.
        def f(*, x: int): ...  # pyright: ignore[reportUnknownParameterType, reportMissingReturnType]
        _check(f)  # pyright: ignore[reportUnknownArgumentType]




# ---------------------------------------------------------------------------
# Wire shapes that no value can cross
# ---------------------------------------------------------------------------


@dataclasses.dataclass
class _WithInitFalse:
    name: str
    count: int = dataclasses.field(default=0, init=False)


@dataclasses.dataclass
class _WithPlainDefault:
    name: str
    count: int = dataclasses.field(default=0)


class _TemporalSeconds(BaseModel):
    model_config = ConfigDict(ser_json_temporal='seconds')
    ts: datetime.datetime


class _TemporalMilliseconds(BaseModel):
    model_config = ConfigDict(ser_json_temporal='milliseconds')
    day: datetime.date


class _TemporalIso(BaseModel):
    model_config = ConfigDict(ser_json_temporal='iso8601')
    ts: datetime.datetime


class _TemporalSecondsNoTemporalField(BaseModel):
    model_config = ConfigDict(ser_json_temporal='seconds')
    name: str
    count: int


class _TimedeltaFloatOnDatetime(BaseModel):
    model_config = ConfigDict(ser_json_timedelta='float')
    ts: datetime.datetime
    day: datetime.date


class _TemporalSecondsComputedDatetime(BaseModel):
    model_config = ConfigDict(ser_json_temporal='seconds')
    name: str

    @computed_field
    @property
    def stamp(self) -> datetime.datetime:
        return datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC)


class _PlainDefaultConfigInner(BaseModel):
    ts: datetime.datetime


class _SecondsOuterWithOwnConfigInner(BaseModel):
    model_config = ConfigDict(ser_json_temporal='seconds')
    name: str
    inner: _PlainDefaultConfigInner


@dataclasses.dataclass
class _PlainDataclassWithTs:
    ts: datetime.datetime


class _SecondsOuterWithPlainDataclass(BaseModel):
    model_config = ConfigDict(ser_json_temporal='seconds')
    inner: list[_PlainDataclassWithTs]


class _SecondsOuterWithDictOfTimes(BaseModel):
    model_config = ConfigDict(ser_json_temporal='seconds')
    times: dict[str, datetime.time]


@dataclasses.dataclass
class _DataclassTemporalSeconds:
    __pydantic_config__ = ConfigDict(ser_json_temporal='seconds')
    ts: datetime.datetime


@dataclasses.dataclass
class _DataclassTemporalSecondsNoTemporalField:
    __pydantic_config__ = ConfigDict(ser_json_temporal='seconds')
    name: str


@dataclasses.dataclass
class _DerivedInitFalse:
    first: int
    second: int
    total: int = dataclasses.field(init=False)

    def __post_init__(self) -> None:
        self.total = self.first + self.second


class _ComputedBytes(BaseModel):
    name: str

    @computed_field
    @property
    def raw(self) -> bytes:
        return b'abc'


class _DeferredComputedInt(BaseModel):
    model_config = ConfigDict(defer_build=True)

    name: str

    @computed_field
    @property
    def size(self) -> int:
        return len(self.name)


class _DeferredComputedBytes(BaseModel):
    model_config = ConfigDict(defer_build=True)

    name: str

    @computed_field
    @property
    def raw(self) -> bytes:
        return b'abc'


@pydantic.dataclasses.dataclass(config=ConfigDict(defer_build=True))
class _DeferredCachedBytes:
    name: str

    @computed_field
    @functools.cached_property
    def raw(self) -> bytes:
        return b'abc'


@pydantic.dataclasses.dataclass(config=ConfigDict(defer_build=True))
class _DeferredCachedInt:
    name: str

    @computed_field
    @functools.cached_property
    def size(self) -> int:
        return len(self.name)


class _TypeNamedFieldWithSeconds(BaseModel):
    model_config = ConfigDict(ser_json_temporal='seconds')

    type: str
    at: datetime.datetime


class _ComputedInt(BaseModel):
    name: str

    @computed_field
    @property
    def size(self) -> int:
        return len(self.name)


@pydantic.dataclasses.dataclass
class _PydanticComputedBytes:
    name: str

    @computed_field
    @property
    def raw(self) -> bytes:
        return b'abc'


@pydantic.dataclasses.dataclass
class _PydanticComputedInt:
    name: str

    @computed_field
    @property
    def size(self) -> int:
        return len(self.name)


@pydantic.dataclasses.dataclass
class _PydanticComputedJsonValue:
    name: str

    @computed_field
    @property
    def extra(self) -> JsonValue:
        return {'k': 1}


class TestWireShapesNoValueCanCross:
    def test_dataclass_init_false_field_rejected_as_argument(self) -> None:
        def f(*, m: _WithInitFalse) -> Result[int, TaskError]: ...
        with pytest.raises(SignatureValidationError, match=r'_WithInitFalse\.count'):
            _check(f)

    def test_dataclass_init_false_field_rejected_as_return(self) -> None:
        def f() -> Result[_WithInitFalse, TaskError]: ...
        with pytest.raises(SignatureValidationError, match='init=False'):
            _check(f)

    def test_dataclass_with_a_plain_default_accepted(self) -> None:
        def f(*, m: _WithPlainDefault) -> Result[_WithPlainDefault, TaskError]: ...
        _check(f)

    @pytest.mark.parametrize(
        ('model', 'setting'),
        [
            (_TemporalSeconds, 'ser_json_temporal'),
            (_TemporalMilliseconds, 'ser_json_temporal'),
            (_DataclassTemporalSeconds, 'ser_json_temporal'),
            (_SecondsOuterWithPlainDataclass, 'ser_json_temporal'),
            (_SecondsOuterWithDictOfTimes, 'ser_json_temporal'),
            (list[_TemporalSeconds], 'ser_json_temporal'),
        ],
    )
    def test_serializer_setting_that_writes_a_number_rejected(
        self, model: Any, setting: str,
    ) -> None:
        def f() -> None: ...
        f.__annotations__ = {'return': Result[model, TaskError]}
        with pytest.raises(SignatureValidationError, match=setting):
            _check(f)

    @pytest.mark.parametrize(
        'model',
        [
            _TemporalIso,
            _TemporalSecondsNoTemporalField,
            _TimedeltaFloatOnDatetime,
            _TemporalSecondsComputedDatetime,
            _SecondsOuterWithOwnConfigInner,
            _DataclassTemporalSecondsNoTemporalField,
        ],
    )
    def test_serializer_setting_without_a_field_that_it_changes_accepted(
        self, model: Any,
    ) -> None:
        def f() -> None: ...
        f.__annotations__ = {'return': Result[model, TaskError]}
        _check(f)

    def test_dataclass_init_false_without_a_default_accepted(self) -> None:
        def f(*, m: _DerivedInitFalse) -> Result[_DerivedInitFalse, TaskError]: ...
        _check(f)

    def test_computed_field_returning_bytes_rejected(self) -> None:
        def f() -> Result[_ComputedBytes, TaskError]: ...
        with pytest.raises(
            SignatureValidationError,
            match="BaseModel computed field '_ComputedBytes.raw'",
        ):
            _check(f)

    def test_pydantic_dataclass_computed_field_returning_bytes_rejected(self) -> None:
        def f() -> Result[_PydanticComputedBytes, TaskError]: ...
        with pytest.raises(
            SignatureValidationError,
            match="dataclass computed field '_PydanticComputedBytes.raw'",
        ):
            _check(f)

    def test_pydantic_dataclass_computed_field_returning_int_accepted(self) -> None:
        def f() -> Result[_PydanticComputedInt, TaskError]: ...
        _check(f)

    def test_pydantic_dataclass_computed_field_returning_json_value_accepted(self) -> None:
        def f() -> Result[_PydanticComputedJsonValue, TaskError]: ...
        _check(f)

    def test_deferred_model_computed_field_returning_bytes_rejected(self) -> None:
        def f() -> Result[_DeferredComputedBytes, TaskError]: ...
        with pytest.raises(
            SignatureValidationError,
            match="BaseModel computed field '_DeferredComputedBytes.raw'",
        ):
            _check(f)

    def test_deferred_model_computed_field_returning_int_accepted(self) -> None:
        def f() -> Result[_DeferredComputedInt, TaskError]: ...
        _check(f)

    def test_deferred_dataclass_cached_property_returning_bytes_rejected(self) -> None:
        def f() -> Result[_DeferredCachedBytes, TaskError]: ...
        with pytest.raises(
            SignatureValidationError,
            match="dataclass computed field '_DeferredCachedBytes.raw'",
        ):
            _check(f)

    def test_deferred_dataclass_cached_property_returning_int_accepted(self) -> None:
        def f() -> Result[_DeferredCachedInt, TaskError]: ...
        _check(f)

    def test_serializer_setting_found_in_a_model_with_a_field_named_type(self) -> None:
        def f() -> Result[_TypeNamedFieldWithSeconds, TaskError]: ...
        with pytest.raises(SignatureValidationError, match='ser_json_temporal'):
            _check(f)

    def test_computed_field_returning_int_accepted(self) -> None:
        def f() -> Result[_ComputedInt, TaskError]: ...
        _check(f)
