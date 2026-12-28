"""Compiles Python type annotations once into frozen native `_core.TypePlan` objects.

Every declared type expression (primitives, dataclasses, TypedDicts, pydantic
models, enums, literals, containers, optionals, unions, recursive types, run
refs, opaque IDs, outcomes, and hook inputs) is lowered once into a flat node
table and cached with an LRU cache so per-value encode and decode pay zero
Python reflection or closure overhead.
"""

from __future__ import annotations

import dataclasses
import enum
import sys
import types
import typing
import uuid
from collections.abc import Mapping, Sequence
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from typing import Any, Final, Literal, cast, get_args, get_origin

import perennial._core as _core
from perennial._catalog.defaults import STORED_VALUE_MAXIMUM
from perennial._outcomes import Completed, Err, NodeNotEnded, NotCompleted, Ok
from perennial._runs import (
    ChangeToken,
    ChildProcessIncidentId,
    DurableRunRef,
    EncodedValue,
    FeedPosition,
    GraphRunRef,
    PageCursor,
    QuarantineId,
    TaskRunId,
    TaskRunRef,
    WorkerId,
    WorkflowRunId,
)
from perennial.core.codec_failures import (
    AboveStoredMaximum,
    BytesNotJson,
    CoreRefusedValue,
    DatetimeNotTimezoneAware,
    DatetimeOutsideUtcYears,
    DecodeFailure,
    EncodeFailure,
    MemberMissing,
    MemberNotInType,
    NestingTooDeep,
    NoUnionBranch,
    NumberNotFinite,
    ObjectKeyNotText,
    TextAboveLimit,
    TextNotUtf8,
    TypeCannotCrossWire,
    ValueRefused,
    WrongJsonKind,
)
from perennial.core.pieces import Pieces

# Kind bitflags matching `bridge/src/encode/plan.rs` (`1 << 0` .. `1 << 6`).
class _KindBit(enum.IntFlag):
    NONE = enum.auto()
    BOOL = enum.auto()
    INT = enum.auto()
    FLOAT = enum.auto()
    STR = enum.auto()
    LIST = enum.auto()
    DICT = enum.auto()


_KIND_NONE: Final[int] = int(_KindBit.NONE)
_KIND_BOOL: Final[int] = int(_KindBit.BOOL)
_KIND_INT: Final[int] = int(_KindBit.INT)
_KIND_FLOAT: Final[int] = int(_KindBit.FLOAT)
_KIND_STR: Final[int] = int(_KindBit.STR)
_KIND_LIST: Final[int] = int(_KindBit.LIST)
_KIND_DICT: Final[int] = int(_KindBit.DICT)

_OPAQUE_IDS: Final[dict[type[object], str]] = {
    TaskRunId: 'TaskRunId',
    WorkflowRunId: 'WorkflowRunId',
    QuarantineId: 'QuarantineId',
    WorkerId: 'WorkerId',
    ChildProcessIncidentId: 'ChildProcessIncidentId',
    FeedPosition: 'FeedPosition',
    ChangeToken: 'ChangeToken',
    PageCursor: 'PageCursor',
}

_PLANS_KEPT: Final[int] = 1_024
"""Engine tuning: maximum compiled native plans kept in the cache."""

_helpers_cache: _core.CodecHelpers | None = None
_any_plan_cache: _core.TypePlan | None = None
_helpers_have_pydantic: bool = False
_plan_cache: dict[object, _core.TypePlan] = {}


def _codec_helpers() -> _core.CodecHelpers:
    """Build and cache the frozen `_core.CodecHelpers` once on first codec use."""
    global _helpers_cache, _helpers_have_pydantic
    if _helpers_cache is not None:
        return _helpers_cache

    from perennial._context import RunEndHookInput, StepEndHookInput
    from perennial.core import codec as _codec

    support = _codec.codec_plan_support()
    pydantic_mod = sys.modules.get('pydantic')
    base_model: object = getattr(pydantic_mod, 'BaseModel', None) if pydantic_mod is not None else None
    _helpers_have_pydantic = base_model is not None

    # SAFETY: boundary configuration dictionary mapping helper names to Python classes/callables, read once by `_core.CodecHelpers`.
    cfg: dict[str, object] = {
        'datetime': datetime,
        'date': date,
        'time': time,
        'timedelta': timedelta,
        'timezone_utc': timezone.utc,
        'Decimal': Decimal,
        'UUID': uuid.UUID,
        'Enum': enum.Enum,
        'Mapping': Mapping,
        'is_dataclass': dataclasses.is_dataclass,
        'dataclasses_fields': dataclasses.fields,
        'BaseModel': base_model,
        'EncodedValue': EncodedValue,
        'NodeBindingPlaceholder': _codec.NodeBindingPlaceholder,
        'TaskRunId': TaskRunId,
        'WorkflowRunId': WorkflowRunId,
        'QuarantineId': QuarantineId,
        'WorkerId': WorkerId,
        'ChildProcessIncidentId': ChildProcessIncidentId,
        'FeedPosition': FeedPosition,
        'ChangeToken': ChangeToken,
        'PageCursor': PageCursor,
        'TaskRunRef': TaskRunRef,
        'DurableRunRef': DurableRunRef,
        'GraphRunRef': GraphRunRef,
        'Completed': Completed,
        'NotCompleted': NotCompleted,
        'NodeNotEnded': NodeNotEnded,
        'RunEndHookInput': RunEndHookInput,
        'StepEndHookInput': StepEndHookInput,
        'refusal_of_class': support.refusal_of_class,
        'model_problems': _codec.model_problems,
        'encode_not_completed': support.encode_not_completed,
        'decode_graph_outcome_union': support.decode_graph_outcome_union,
        'parse_iso_datetime': _codec.parse_iso_datetime,
        'date_fromisoformat': date.fromisoformat,
        'time_fromisoformat': time.fromisoformat,
        'is_same_json': _codec.is_same_json,
        'TypeCannotCrossWire': TypeCannotCrossWire,
        'NumberNotFinite': NumberNotFinite,
        'DatetimeNotTimezoneAware': DatetimeNotTimezoneAware,
        'DatetimeOutsideUtcYears': DatetimeOutsideUtcYears,
        'NestingTooDeep': NestingTooDeep,
        'ObjectKeyNotText': ObjectKeyNotText,
        'CoreRefusedValue': CoreRefusedValue,
        'AboveStoredMaximum': AboveStoredMaximum,
        'MemberNotInType': MemberNotInType,
        'BytesNotJson': BytesNotJson,
        'TextNotUtf8': TextNotUtf8,
        'WrongJsonKind': WrongJsonKind,
        'MemberMissing': MemberMissing,
        'ValueRefused': ValueRefused,
        'NoUnionBranch': NoUnionBranch,
    }
    _helpers_cache = _core.CodecHelpers(cfg)
    return _helpers_cache


def any_plan() -> _core.TypePlan:
    """The cached native plan for untyped `Any` / `object` values."""
    global _any_plan_cache
    if _any_plan_cache is None:
        _any_plan_cache = _core.TypePlan([{'kind': 'any'}], 0, _codec_helpers(), False, False)
    return _any_plan_cache


# SAFETY: `declared` is a Python type expression, which the standard library has no type for.
def plan_of(declared: object) -> _core.TypePlan:
    """Return the cached frozen `_core.TypePlan` for `declared`.

    Plans whose record fields are not yet final (for example a forward reference
    read while its module is still being imported) are not cached, so the next
    call re-resolves once the missing class is defined.
    """
    try:
        cached = _plan_cache.get(declared)
    except TypeError:
        plan, _ = _compile_plan(declared)
        return plan
    if cached is not None:
        return cached
    plan, is_final = _compile_plan(declared)
    if is_final:
        if len(_plan_cache) >= _PLANS_KEPT:
            _plan_cache.pop(next(iter(_plan_cache)))
        _plan_cache[declared] = plan
    return plan


# SAFETY: `declared` is a Python type expression.
def _compile_plan(declared: object) -> tuple[_core.TypePlan, bool]:
    from perennial._context import RunEndHookInput, StepEndHookInput
    from perennial.core import codec as _codec

    # Refresh BaseModel in helpers if pydantic was imported after helpers init.
    if _helpers_cache is not None and not _helpers_have_pydantic and 'pydantic' in sys.modules:
        _refresh_helpers_for_pydantic()

    unwrapped = _codec.unwrap_type(declared)
    origin = get_origin(unwrapped)
    root_is_encoded_value = unwrapped is EncodedValue
    root_is_hook_input = (
        unwrapped is RunEndHookInput
        or unwrapped is StepEndHookInput
        or origin is RunEndHookInput
        or origin is StepEndHookInput
    )
    builder = _PlanBuilder()
    root_id = builder.compile(declared)
    builder.finish()
    plan = _core.TypePlan(
        builder.nodes,
        root_id,
        _codec_helpers(),
        root_is_encoded_value,
        root_is_hook_input,
    )
    return plan, builder.final


def _refresh_helpers_for_pydantic() -> None:
    """If `pydantic` was imported lazily after `_helpers_cache` was built, refresh once."""
    global _helpers_cache, _any_plan_cache
    _helpers_cache = None
    _any_plan_cache = None
    _plan_cache.clear()


# SAFETY: `native` is a parsed JSON primitive returned by `_core.parse_json_bytes`.
def _json_kind_bit(native: object) -> int:
    if native is None:
        return _KIND_NONE
    if type(native) is bool:
        return _KIND_BOOL
    if type(native) is int:
        return _KIND_INT
    if type(native) is float:
        return _KIND_FLOAT
    if type(native) is str:
        return _KIND_STR
    if type(native) is list:
        return _KIND_LIST
    if type(native) is dict:
        return _KIND_DICT
    return 0


def _is_slots_only(cls: type[object]) -> bool:
    """True iff instances of `cls` have no `__dict__` (every base defines `__slots__` without `__dict__`)."""
    for base in cls.__mro__:
        if base is object:
            continue
        if '__slots__' not in base.__dict__:
            return False
        slots = base.__dict__.get('__slots__')
        if isinstance(slots, str):
            if slots == '__dict__':
                return False
        elif slots is not None and '__dict__' in slots:
            return False
    return True


def _has_any_slots(cls: type[object]) -> bool:
    """True iff `cls` or any non-`object` base defines `__slots__`."""
    return any('__slots__' in base.__dict__ for base in cls.__mro__ if base is not object)


# SAFETY: `origin` and `tp` are Python type expressions from `get_origin`/`unwrap_type`.
def _as_runtime_class(origin: object, tp: object) -> type[object] | None:
    """Return `origin` if it is a runtime class, else `tp` if it is one, else `None`."""
    if isinstance(origin, type):
        # SAFETY: `isinstance(origin, type)` checks that `origin` is a runtime class object.
        return cast('type[object]', origin)
    if isinstance(tp, type):
        # SAFETY: `isinstance(tp, type)` checks that `tp` is a runtime class object.
        return cast('type[object]', tp)
    return None


def _dataclass_has_custom_validation(cls: type[object]) -> bool:
    """True iff constructing `cls(**args)` can validate beyond field types."""
    if hasattr(cls, '__post_init__') or hasattr(cls, '__pydantic_validator__'):
        return True
    init_fn = getattr(cls, '__init__', None)
    init_code = getattr(init_fn, '__code__', None)
    if init_code is None or getattr(init_code, 'co_filename', None) != '<string>':
        return True
    setattr_fn = getattr(cls, '__setattr__', None)
    if setattr_fn is not object.__setattr__:
        params = getattr(cls, '__dataclass_params__', None)
        is_frozen = bool(getattr(params, 'frozen', False))
        setattr_code = getattr(setattr_fn, '__code__', None)
        is_generated_frozen = is_frozen and getattr(setattr_code, 'co_filename', None) == '<string>'
        if not is_generated_frozen:
            return True
    return False


def _dataclass_plain_dict_access(cls: type[object], field_names: Sequence[str], slots_only: bool) -> bool:
    if slots_only:
        return False
    if cls.__getattribute__ is not object.__getattribute__ or hasattr(cls, '__getattr__'):
        return False
    for name in field_names:
        for base in cls.__mro__:
            if name in base.__dict__:
                attr = base.__dict__.get(name)
                if hasattr(attr, '__get__'):
                    return False
    return True


def _pydantic_has_custom_validation(cls: type[object]) -> bool:
    """True iff a pydantic model has field/model validators, constraints, aliases, or RootModel."""
    if bool(getattr(cls, '__pydantic_root_model__', False)):
        return True
    decs = getattr(cls, '__pydantic_decorators__', None)
    if decs is not None and (
        getattr(decs, 'field_validators', None)
        or getattr(decs, 'model_validators', None)
        or getattr(decs, 'root_validators', None)
        or getattr(decs, 'validators', None)
    ):
        return True
    raw_config: object = getattr(cls, 'model_config', None)
    if isinstance(raw_config, Mapping):
        # SAFETY: pydantic's `model_config` is a string-keyed mapping (`ConfigDict`).
        config = cast('Mapping[str, object]', raw_config)
        if config.get('extra') == 'allow' or config.get('strict'):
            return True
    raw_fields: object = getattr(cls, 'model_fields', None)
    if isinstance(raw_fields, Mapping):
        # SAFETY: pydantic's `model_fields` maps field names to `FieldInfo` objects.
        for info in cast('Mapping[str, object]', raw_fields).values():
            if getattr(info, 'metadata', None):
                return True
    return False


class _PlanBuilder:
    """Lowers a Python type expression graph into a flat `list[dict[str, object]]`."""

    __slots__ = ('nodes', '_seen', '_forwards', 'final')

    def __init__(self) -> None:
        # SAFETY: tagged node-description dicts lowered once across the PyO3 `_core.TypePlan` boundary.
        self.nodes: list[dict[str, object]] = []
        self._seen: dict[object, int] = {}
        self._forwards: dict[int, int] = {}
        self.final: bool = True

    # SAFETY: `desc` is a tagged node-description dict passed to `_core.TypePlan`.
    def _add(self, desc: dict[str, object]) -> int:
        idx = len(self.nodes)
        self.nodes.append(desc)
        return idx

    # SAFETY: `desc` is a tagged node-description dict passed to `_core.TypePlan`.
    def _place(self, target_id: int | None, desc: dict[str, object]) -> int:
        if target_id is None:
            return self._add(desc)
        self.nodes[target_id] = desc
        return target_id

    def finish(self) -> None:
        """Resolve any placeholder nodes that forwarded to an already-seen target node."""
        if not self._forwards:
            return
        for src, dst in self._forwards.items():
            visited: set[int] = {src}
            cur = dst
            while cur in self._forwards and cur not in visited:
                visited.add(cur)
                cur = self._forwards[cur]
            self.nodes[src] = self.nodes[cur]

    # SAFETY: `declared` is a Python type expression.
    def compile(self, declared: object, target_id: int | None = None, *, _unwrapped: bool = False) -> int:
        from perennial._context import RunEndHookInput, StepEndHookInput
        from perennial.core import codec as _codec

        support = _codec.codec_plan_support()
        if not _unwrapped:
            cur = _codec.peel_qualifiers(declared)
            alias_key: tuple[object, ...] | None = None
            if isinstance(cur, typing.TypeAliasType):
                alias_key = ('alias', cur)
            else:
                cur_origin = get_origin(cur)
                if isinstance(cur_origin, typing.TypeAliasType):
                    alias_key = ('alias', cur_origin, tuple(_codec.type_key(a) for a in get_args(cur)))
            if alias_key is not None:
                if alias_key in self._seen:
                    existing = self._seen[alias_key]
                    if target_id is not None and target_id != existing:
                        self._forwards[target_id] = existing
                    return existing
                tp = _codec.unwrap_type(cur)
                if (
                    isinstance(tp, typing.TypeAliasType)
                    or isinstance(get_origin(tp), typing.TypeAliasType)
                    or _codec.type_has_no_end(tp)
                ):
                    return self._place(
                        target_id, {'kind': 'py_delegate', 'reader': support.unsupported_reader(tp), 'name': str(tp)}
                    )
                node_id = self._add({'kind': 'any'}) if target_id is None else target_id
                self._seen[alias_key] = node_id
                actual = self.compile(tp, target_id=node_id, _unwrapped=True)
                if actual != node_id:
                    self._forwards[node_id] = actual
                return node_id
            tp = _codec.unwrap_type(cur)
        else:
            tp = declared

        if tp is Any or tp is object or isinstance(tp, typing.TypeVar):
            return self._place(target_id, {'kind': 'any'})
        if _codec.is_none_type(tp):
            return self._place(target_id, {'kind': 'none'})
        if _codec.is_never_type(tp):
            return self._place(target_id, {'kind': 'never'})
        if tp is bool:
            return self._place(target_id, {'kind': 'bool'})
        if tp is int:
            return self._place(target_id, {'kind': 'int'})
        if tp is float:
            return self._place(target_id, {'kind': 'float'})
        if tp is str:
            return self._place(target_id, {'kind': 'str'})
        if tp is bytes:
            return self._place(target_id, {'kind': 'bytes'})
        if tp is EncodedValue:
            return self._place(target_id, {'kind': 'encoded_value'})
        if tp is uuid.UUID:
            return self._place(target_id, {'kind': 'uuid'})
        if tp is datetime:
            return self._place(target_id, {'kind': 'datetime'})
        if tp is date:
            return self._place(target_id, {'kind': 'date'})
        if tp is time:
            return self._place(target_id, {'kind': 'time'})
        if tp is timedelta:
            return self._place(target_id, {'kind': 'timedelta'})
        if tp is Decimal:
            return self._place(target_id, {'kind': 'decimal'})

        origin = get_origin(tp)
        args = get_args(tp)

        # Literal[...]
        if origin is Literal:
            return self._compile_literal(args, target_id=target_id)

        # Union / Optional
        if origin is typing.Union or origin is types.UnionType:
            return self._compile_union(_codec.union_members(tp), target_id=target_id)

        # Completed[T]
        if tp is Completed or origin is Completed:
            inner = self.compile(args[0] if args else object)
            return self._place(target_id, {'kind': 'completed', 'inner': inner})

        # Hook inputs -> delegate to exact Python reader
        if (
            tp is RunEndHookInput
            or tp is StepEndHookInput
            or origin is RunEndHookInput
            or origin is StepEndHookInput
        ):
            hook_cls = _as_runtime_class(origin, tp)
            if hook_cls is not None:
                reader = support.hook_input_reader(hook_cls, args)
                if reader is not None:
                    return self._place(
                        target_id, {'kind': 'py_delegate', 'reader': reader, 'name': hook_cls.__name__}
                    )

        # Run refs
        if tp is TaskRunRef or origin is TaskRunRef:
            return self._place(target_id, {'kind': 'task_run_ref'})
        if tp is DurableRunRef or origin is DurableRunRef:
            return self._place(target_id, {'kind': 'durable_run_ref'})
        if tp is GraphRunRef or origin is GraphRunRef:
            return self._place(target_id, {'kind': 'graph_run_ref'})

        # Containers
        if origin is list or origin is Sequence or tp is list or tp is Sequence:
            elem = self.compile(args[0] if args else object)
            return self._place(target_id, {'kind': 'list', 'elem': elem})
        if origin is set or origin is frozenset or tp is set or tp is frozenset:
            elem = self.compile(args[0] if args else object)
            frozen = origin is frozenset or tp is frozenset
            return self._place(target_id, {'kind': 'set', 'elem': elem, 'frozen': frozen})
        if origin is tuple or tp is tuple:
            if not args:
                elem = self.compile(object)
                return self._place(target_id, {'kind': 'tuple_variadic', 'elem': elem})
            if len(args) == 2 and args[1] is Ellipsis:
                elem = self.compile(args[0])
                return self._place(target_id, {'kind': 'tuple_variadic', 'elem': elem})
            if args == ((),):
                return self._place(target_id, {'kind': 'tuple_fixed', 'elems': []})
            elems = [self.compile(a) for a in args]
            return self._place(target_id, {'kind': 'tuple_fixed', 'elems': elems})
        if origin is dict or origin is Mapping or tp is dict or tp is Mapping:
            raw_k = args[0] if len(args) >= 1 else str
            k_tp = _codec.unwrap_type(raw_k)
            v_tp = args[1] if len(args) >= 2 else object
            key_is_plain_str = k_tp is str or k_tp is Any or k_tp is object
            k_node = self.compile(raw_k)
            v_node = self.compile(v_tp)
            return self._place(
                target_id, {'kind': 'dict', 'key': k_node, 'val': v_node, 'key_is_plain_str': key_is_plain_str}
            )

        # Classes: opaque IDs, Enums, Dataclasses, TypedDicts, Pydantic models
        cls_obj = _as_runtime_class(origin, tp)
        if cls_obj is not None:
            if cls_obj in _OPAQUE_IDS:
                return self._place(target_id, {'kind': 'opaque_id', 'name': _OPAQUE_IDS[cls_obj]})
            if issubclass(cls_obj, enum.Enum):
                return self._compile_enum(cls_obj, target_id=target_id)
            if support.is_pydantic_model_class(cls_obj):
                return self._compile_pydantic(cls_obj, tp, target_id=target_id)
            if typing.is_typeddict(cls_obj):
                return self._compile_typed_dict(cls_obj, args, tp, target_id=target_id)
            if dataclasses.is_dataclass(cls_obj):
                return self._compile_dataclass(cls_obj, args, tp, target_id=target_id)

        # Unsupported wire type: delegate so exact `PerennialDefect` is raised at decode time.
        return self._place(
            target_id, {'kind': 'py_delegate', 'reader': support.unsupported_reader(tp), 'name': str(tp)}
        )

    def _precompile_items(self, items: Sequence[object]) -> list[tuple[bytes, object, int, object]]:
        out: list[tuple[bytes, object, int, object]] = []
        for item in items:
            encoded = encode_any_bytes(item)
            if not isinstance(encoded, Ok):
                continue
            raw = encoded.value
            ok, parsed = _core.parse_json_bytes(raw)
            if not ok:
                continue
            bit = _json_kind_bit(parsed)
            out.append((raw, item, bit, parsed))
        return out

    def _compile_literal(self, allowed: tuple[object, ...], target_id: int | None = None) -> int:
        members = self._precompile_items(allowed)
        return self._place(target_id, {'kind': 'literal', 'allowed_repr': repr(allowed), 'members': members})

    def _compile_enum(self, cls: type[enum.Enum], target_id: int | None = None) -> int:
        members = self._precompile_items(list(cls))
        allowed_kinds = 0
        for _, _, bit, _ in members:
            allowed_kinds |= bit
        if allowed_kinds & _KIND_FLOAT:
            allowed_kinds |= _KIND_INT  # float enum reads int too
        cls_missing = getattr(cls, '_missing_', None)
        base_missing = getattr(enum.Enum, '_missing_', None)
        has_missing = getattr(cls_missing, '__func__', None) is not getattr(base_missing, '__func__', None)
        has_missing_or_flag = has_missing or issubclass(cls, enum.Flag)
        return self._place(
            target_id,
            {
                'kind': 'enum',
                'cls': cls,
                'name': cls.__name__,
                'allowed_kinds': allowed_kinds,
                'has_missing_or_flag': has_missing_or_flag,
                'members': members,
            },
        )

    # SAFETY: `key_tp` is a Python type expression (may be parameterized generic) passed to `_codec.type_key`.
    def _compile_dataclass(
        self, cls: type[object], args: tuple[object, ...], key_tp: object, target_id: int | None = None
    ) -> int:
        from perennial.core import codec as _codec

        support = _codec.codec_plan_support()
        key = ('dc', _codec.type_key(key_tp))
        if key in self._seen:
            existing = self._seen[key]
            if target_id is not None and target_id != existing:
                self._forwards[target_id] = existing
            return existing
        node_id = self._add({'kind': 'any'}) if target_id is None else target_id  # placeholder for cycles
        self._seen[key] = node_id

        # SAFETY: caller proved `dataclasses.is_dataclass(cls)` and `isinstance(cls, type)`.
        declared = dataclasses.fields(cast('Any', cls))
        fields_info = support.types_of_fields(cls, args)
        if not fields_info.final:
            self.final = False
        hints = fields_info.by_name
        slots_only = _is_slots_only(cls)
        has_any_slots = _has_any_slots(cls)
        has_custom = _dataclass_has_custom_validation(cls)
        field_names = [f.name for f in declared]
        plain_dict = _dataclass_plain_dict_access(cls, field_names, slots_only)
        sole_field_has_cls_default = len(field_names) == 1 and any(
            field_names[0] in base.__dict__ for base in cls.__mro__ if base is not object
        )
        all_init_positional = (not has_custom) and all(not f.kw_only for f in declared if f.init)

        # SAFETY: field-description dicts passed across the PyO3 `_core.TypePlan` boundary.
        field_descs: list[dict[str, object]] = []
        for f in declared:
            ft: object = hints.get(f.name, object)
            f_node = self.compile(ft)
            has_default = f.default is not dataclasses.MISSING or f.default_factory is not dataclasses.MISSING
            required = f.init and not has_default
            if f.default is not dataclasses.MISSING:
                def_kind, def_val = 'value', f.default
            elif f.default_factory is not dataclasses.MISSING:
                def_kind, def_val = 'factory', f.default_factory
            else:
                def_kind, def_val = 'none', None
            field_descs.append(
                {
                    'name': f.name,
                    'node': f_node,
                    'init': f.init,
                    'required': required,
                    'is_literal': support.is_literal(ft),
                    'default_kind': def_kind,
                    'default': def_val,
                }
            )

        self.nodes[node_id] = {
            'kind': 'dataclass',
            'cls': cls,
            'name': cls.__name__,
            'slots_only': slots_only,
            'has_any_slots': has_any_slots,
            'plain_dict_access': plain_dict,
            'sole_field_has_cls_default': sole_field_has_cls_default,
            'has_custom_validation': has_custom,
            'all_init_positional': all_init_positional,
            'fields': field_descs,
        }
        return node_id

    # SAFETY: `key_tp` is a Python type expression passed to `_codec.type_key`.
    def _compile_typed_dict(
        self, cls: type[object], args: tuple[object, ...], key_tp: object, target_id: int | None = None
    ) -> int:
        from perennial.core import codec as _codec

        support = _codec.codec_plan_support()
        key = ('td', _codec.type_key(key_tp))
        if key in self._seen:
            existing = self._seen[key]
            if target_id is not None and target_id != existing:
                self._forwards[target_id] = existing
            return existing
        node_id = self._add({'kind': 'any'}) if target_id is None else target_id
        self._seen[key] = node_id

        fields_info = support.types_of_fields(cls, args)
        if not fields_info.final:
            self.final = False
        hints = fields_info.by_name
        req = _codec.required_members(cls)
        # SAFETY: field-description dicts passed across the PyO3 `_core.TypePlan` boundary.
        field_descs: list[dict[str, object]] = []
        for fname, ft in hints.items():
            f_node = self.compile(ft)
            field_descs.append(
                {
                    'name': fname,
                    'node': f_node,
                    'required': fname in req,
                    'is_literal': support.is_literal(ft),
                }
            )
        self.nodes[node_id] = {
            'kind': 'typed_dict',
            'name': cls.__name__,
            'fields': field_descs,
        }
        return node_id

    # SAFETY: `key_tp` is a Python type expression passed to `_codec.type_key`.
    def _compile_pydantic(
        self, cls: type[object], key_tp: object, target_id: int | None = None
    ) -> int:
        from perennial.core import codec as _codec

        support = _codec.codec_plan_support()
        key = ('pm', _codec.type_key(key_tp))
        if key in self._seen:
            existing = self._seen[key]
            if target_id is not None and target_id != existing:
                self._forwards[target_id] = existing
            return existing
        node_id = self._add({'kind': 'any'}) if target_id is None else target_id
        self._seen[key] = node_id

        assert support.is_pydantic_model_class(cls)
        declared = _codec.pydantic_fields(cls)
        if not cls.__pydantic_complete__:
            self.final = False
        is_root = bool(getattr(cls, '__pydantic_root_model__', False))
        keys = [place.key for f in declared for place in f.places]
        simple_places = (
            len(set(keys)) == len(keys) == len(declared)
            and all(len(f.places) == 1 and not f.places[0].path and f.places[0].key == f.name for f in declared)
        )
        has_aliases = not simple_places
        has_custom = _pydantic_has_custom_validation(cls) or has_aliases

        # SAFETY: field-description dicts passed across the PyO3 `_core.TypePlan` boundary.
        field_descs: list[dict[str, object]] = []
        marks_known: list[str] = list(dict.fromkeys(keys))
        marks_needed: list[list[str]] = [
            sorted({place.key for place in f.places}) for f in declared if f.is_required
        ]
        marks_literals: list[tuple[str, int]] = []

        for f in declared:
            f_node = self.compile(f.field_type)
            is_lit = support.is_literal(f.field_type)
            field_descs.append(
                {
                    'name': f.name,
                    'node': f_node,
                    'required': f.is_required,
                    'is_literal': is_lit,
                }
            )
            if is_lit:
                for place in f.places:
                    if not place.path:
                        marks_literals.append((place.key, f_node))

        py_aliased_reader: object = support.model_reader_cls(cls) if has_aliases else None
        self.nodes[node_id] = {
            'kind': 'pydantic',
            'cls': cls,
            'name': cls.__name__,
            'is_root_model': is_root,
            'has_aliases': has_aliases,
            'has_custom_validation': has_custom,
            'fields': field_descs,
            'marks_known': marks_known,
            'marks_needed': marks_needed,
            'marks_literals': marks_literals,
            'py_aliased_reader': py_aliased_reader,
        }
        return node_id

    def _compile_union(self, members: tuple[object, ...], target_id: int | None = None) -> int:
        from perennial.core import codec as _codec

        support = _codec.codec_plan_support()
        takes_none = any(_codec.is_none_type(m) for m in members)
        named = tuple(m for m in members if not _codec.is_none_type(m) and not _codec.is_never_type(m))
        is_outcome = support.is_outcome_union(members)
        if len(named) == 0 and takes_none:
            return self._place(target_id, {'kind': 'none'})
        if len(named) == 1 and takes_none and not is_outcome:
            inner = self.compile(named[0])
            return self._place(target_id, {'kind': 'optional', 'inner': inner})
        if len(named) == 1 and not takes_none and not is_outcome:
            return self.compile(named[0], target_id=target_id)

        forms = support.union_forms_of(named)
        # SAFETY: union member-description dicts passed across the PyO3 `_core.TypePlan` boundary.
        member_descs: list[dict[str, object]] = []
        record_count = 0
        for m in named:
            u = _codec.unwrap_type(m)
            origin = get_origin(u)
            cls_obj = _as_runtime_class(origin, u)
            is_rec = cls_obj is not None and _codec.is_record_class(cls_obj)
            if is_rec:
                record_count += 1
            # Exact runtime class dispatch on encode is safe for dataclasses and pydantic models
            # (TypedDict values are plain `dict`, so they dispatch by marks).
            exact_cls: object = None
            if cls_obj is not None and not typing.is_typeddict(cls_obj) and (
                dataclasses.is_dataclass(cls_obj) or support.is_pydantic_model_class(cls_obj)
            ):
                exact_cls = cls_obj
            m_node = self.compile(m)
            member_descs.append(
                {
                    'node': m_node,
                    'repr_text': repr(m),
                    'is_record': is_rec,
                    'exact_cls': exact_cls,
                }
            )

        return self._place(
            target_id,
            {
                'kind': 'union',
                'takes_none': takes_none,
                'has_multiple_records': record_count > 1,
                'is_outcome_union': is_outcome,
                'compares_scalars': forms.scalars,
                'compares_arrays': forms.arrays,
                'compares_objects': forms.objects,
                'none_error_text': f'None not allowed in union {named!r}',
                'py_members_tuple': members if is_outcome else None,
                'members': member_descs,
            },
        )


# --- Public ergonomic wrappers over the native `TypePlan` ---

# SAFETY: `value` is any user object and `declared` is a Python type expression.
def encode_typed_bytes(
    value: object,
    declared: object,
    *,
    limit: int | None = None,
) -> Ok[bytes] | Err[EncodeFailure | DecodeFailure]:
    """Single-pass native typed encode returning canonical UTF-8 JSON `bytes`."""
    ok, payload = plan_of(declared).encode_bytes(value, limit)
    if ok:
        # SAFETY: `TypePlan.encode_bytes` returns `(True, bytes)` on success.
        return Ok(cast('bytes', payload))
    # SAFETY: `TypePlan.encode_bytes` returns `(False, (phase, failure))` on refusal.
    _phase, failure = cast('tuple[str, EncodeFailure | DecodeFailure]', payload)
    return Err(failure)


# SAFETY: `value` is any user object and `declared` is a Python type expression.
def encode_typed_output(
    value: object,
    declared: object,
    *,
    limit: int | None = None,
) -> tuple[bool, object]:
    """Single-pass native typed encode returning `(True, EncodedOutput)` or `(False, (phase, failure))`."""
    return plan_of(declared).encode_output(value, limit)


# SAFETY: `value` is any user object.
def encode_any_bytes(value: object, *, limit: int | None = None) -> Ok[bytes] | Err[EncodeFailure]:
    """Single-pass native untyped encode returning canonical UTF-8 JSON `bytes`."""
    ok, payload = any_plan().encode_bytes(value, limit)
    if ok:
        # SAFETY: `TypePlan.encode_bytes` returns `(True, bytes)` on success.
        return Ok(cast('bytes', payload))
    # SAFETY: `any_plan().encode_bytes` returns `(False, (phase, EncodeFailure))` on refusal.
    _phase, failure = cast('tuple[str, EncodeFailure]', payload)
    return Err(failure)


# SAFETY: `target_type` is a Python type expression.
def decode_typed_bytes(
    raw: bytes,
    target_type: object,
    *,
    error_map: Mapping[str, type] | None = None,
) -> Ok[object] | Err[DecodeFailure]:
    """Single-pass native streaming decode from UTF-8 JSON `bytes` directly to typed Python objects."""
    try:
        ok, payload = plan_of(target_type).decode_bytes(raw, error_map)
    except RecursionError:
        return Err(ValueRefused('value', 'the value nests too deep for the stack of this thread'))
    if ok:
        return Ok(payload)
    # SAFETY: `TypePlan.decode_bytes` returns `(False, DecodeFailure)` on refusal.
    return Err(cast('DecodeFailure', payload))


# SAFETY: `value` is already-parsed JSON and `target_type` is a Python type expression.
def decode_typed_parsed(
    value: object,
    target_type: object,
    *,
    error_map: Mapping[str, type] | None = None,
) -> Ok[object] | Err[DecodeFailure]:
    """Single-pass native decode from already-parsed Python JSON primitives."""
    try:
        ok, payload = plan_of(target_type).decode_parsed(value, error_map)
    except RecursionError:
        return Err(ValueRefused('value', 'the value nests too deep for the stack of this thread'))
    if ok:
        return Ok(payload)
    # SAFETY: `TypePlan.decode_parsed` returns `(False, DecodeFailure)` on refusal.
    return Err(cast('DecodeFailure', payload))


_PIECE_BUDGET_US: Final[int] = 5_000
"""Slice budget (5 ms) for incremental native encode/decode pieces."""


# SAFETY: `value` is any user object; the compiled plan checks it while writing canonical UTF-8 JSON bytes in 5 ms pieces.
def encode_plan_bytes_in_pieces(
    plan: _core.TypePlan,
    value: object,
    *,
    limit: int | None = None,
) -> Pieces[Ok[bytes] | Err[EncodeFailure | DecodeFailure]]:
    """Single-pass native encode into `bytes` yielding every ~5 ms for the event loop and progress counters."""
    effective = STORED_VALUE_MAXIMUM if limit is None else min(limit, STORED_VALUE_MAXIMUM)
    stepper = plan.start_encode(value, limit=effective, as_output=False)
    while True:
        stepped = stepper.step(_PIECE_BUDGET_US)
        if stepped is None:
            yield
            continue
        ok, payload = stepped
        if ok:
            # SAFETY: `EncodeStepper.step` with `as_output=False` returns `(True, bytes)` on success.
            return Ok(cast('bytes', payload))
        # SAFETY: `EncodeStepper.step` returns `(False, (phase, failure))` on refusal.
        phase, failure = cast('tuple[str, EncodeFailure | DecodeFailure]', payload)
        if phase == 'over_bound':
            if limit is not None:
                return Err(TextAboveLimit(limit))
            return Err(AboveStoredMaximum(STORED_VALUE_MAXIMUM))
        return Err(failure)


# SAFETY: `value` is any user object; the compiled plan writes zero-copy `EncodedOutput` blocks in 5 ms pieces.
def encode_plan_output_in_pieces(
    plan: _core.TypePlan,
    value: object,
    *,
    limit: int | None = None,
) -> Pieces[Ok[_core.EncodedOutput] | Err[tuple[str, EncodeFailure | DecodeFailure]]]:
    """Single-pass native encode into zero-copy `EncodedOutput`, yielding every ~5 ms."""
    effective = STORED_VALUE_MAXIMUM if limit is None else min(limit, STORED_VALUE_MAXIMUM)
    stepper = plan.start_encode(value, limit=effective, as_output=True)
    while True:
        stepped = stepper.step(_PIECE_BUDGET_US)
        if stepped is None:
            yield
            continue
        ok, payload = stepped
        if ok:
            # SAFETY: `EncodeStepper.step` with `as_output=True` returns `(True, EncodedOutput)` on success.
            return Ok(cast('_core.EncodedOutput', payload))
        # SAFETY: `EncodeStepper.step` returns `(False, (phase, failure))` on refusal.
        phase, failure = cast('tuple[str, EncodeFailure | DecodeFailure]', payload)
        if phase == 'over_bound':
            if limit is not None:
                return Err(('over_bound', TextAboveLimit(limit)))
            return Err(('over_bound', AboveStoredMaximum(STORED_VALUE_MAXIMUM)))
        return Err((phase, failure))


# SAFETY: `value` is any user object.
def encode_any_bytes_in_pieces(
    value: object,
    *,
    limit: int | None = None,
    depth: int = 0,
) -> Pieces[Ok[bytes] | Err[EncodeFailure]]:
    """Single-pass untyped native encode into `bytes` in ~5 ms pieces."""
    effective = STORED_VALUE_MAXIMUM if limit is None else min(limit, STORED_VALUE_MAXIMUM)
    stepper = any_plan().start_encode(value, limit=effective, as_output=False, depth=depth)
    while True:
        stepped = stepper.step(_PIECE_BUDGET_US)
        if stepped is None:
            yield
            continue
        ok, payload = stepped
        if ok:
            # SAFETY: `EncodeStepper.step` with `as_output=False` returns `(True, bytes)` on success.
            return Ok(cast('bytes', payload))
        # SAFETY: `any_plan()` stepper returns `(False, (phase, EncodeFailure))` on refusal.
        phase, failure = cast('tuple[str, EncodeFailure]', payload)
        if phase == 'over_bound':
            if limit is not None:
                return Err(TextAboveLimit(limit))
            return Err(AboveStoredMaximum(STORED_VALUE_MAXIMUM))
        return Err(failure)


# SAFETY: `target_type` is a Python type expression.
def decode_plan_bytes_in_pieces(
    plan: _core.TypePlan,
    raw: bytes,
    *,
    error_map: Mapping[str, type] | None = None,
) -> Pieces[Ok[object] | Err[DecodeFailure]]:
    """Single-pass native streaming decode yielding every ~5 ms."""
    stepper = plan.start_decode(raw, error_map)
    while True:
        stepped = stepper.step(_PIECE_BUDGET_US)
        if stepped is None:
            yield
            continue
        ok, payload = stepped
        if ok:
            return Ok(payload)
        # SAFETY: `DecodeStepper.step` returns `(False, DecodeFailure)` on refusal.
        return Err(cast('DecodeFailure', payload))


# SAFETY: `target_type` is a Python type expression.
def decode_typed_bytes_in_pieces(
    raw: bytes,
    target_type: object,
    *,
    error_map: Mapping[str, type] | None = None,
) -> Pieces[Ok[object] | Err[DecodeFailure]]:
    """Single-pass native streaming decode from UTF-8 JSON bytes into `target_type`, yielding every ~5 ms."""
    try:
        return (yield from decode_plan_bytes_in_pieces(plan_of(target_type), raw, error_map=error_map))
    except RecursionError:
        return Err(ValueRefused('value', 'the value nests too deep for the stack of this thread'))
