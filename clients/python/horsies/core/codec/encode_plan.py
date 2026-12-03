"""The encode plan of the ok type of a task: what the one-pass encoder of the
core (``horsies._core.encode_ok_value``) does at each position of a result.

The plan is compiled once per declared type from the core schema of
``TypeAdapter(type)`` and cached. Its nodes have three kinds:

- **direct**: the encoder writes the value itself and does not call
  pydantic. A value passes only when its type is exactly the type of the
  node (``type(value) is str``): a subclass, a wrong type or a value outside
  a ``Literal`` goes to the codec of the node (pydantic, as before).
- **walkable record**: a model or dataclass whose dump is the dump of its
  declared fields in order. The encoder writes each field by the node of the
  field. A field that is not direct is a unit.
- **unit**: pydantic runs the position (``NodeCodec``): validation, dump,
  the scans, the read-back and the lost-field check, on that position only.

The compile fails closed: a node that the plan does not know is a unit, and
a record that has any key, hook or wrapper outside the lists below is a unit.
The lists are allow lists on purpose: a key that pydantic adds later makes a
unit until a test adds it.

A value that a direct node does not accept goes to the codec of the node
(pydantic, after the fence of ``JsonValue`` when the position holds one).
Every node but ``json_value`` has a codec. A value that the walk refuses (a
non-finite float, a reserved key, a field that is missing) is answered with
``WalkRefused``, and a codec that raises with ``UnitRaised``; each names the first position
that fails (``walk_refusal_text``). The caller refuses the result with the
code ``WORKER_SERIALIZATION_ERROR`` and that text. The encoder runs no other
path on the value, so task code of a serializer or a property runs once. A
type with no plan, and an error outcome, keep the path of
``typed.encode_returned_result``.

The plans are cached once per declared type in ``_plan_cache`` (see
``encode_plan_of``). The compile runs in Python and is not on the hot path of
a result: it reads the core schema once, and the Rust plan is built once from
its description (``core.build_encode_plan``).
"""

from __future__ import annotations

import inspect
import types
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from typing import Any, Final, assert_never, cast

from pydantic import TypeAdapter
from pydantic_core import SchemaSerializer, SchemaValidator

import horsies._core as core
from horsies.core.codec.excluded_spans import NO_EXCLUDED_SPANS, ExcludedSpans
from horsies.core.codec.json_value import (
    MAX_TYPED_JSON_DEPTH,
    JsonValue,
    _validate_json_native,
)
from horsies.core.codec.typed import (
    _RESERVED_DISCRIMINATOR,
    _RESERVED_KEY_PREFIXES,
    SCHEMA_VALUE_KEYS,
    Json,
    TypeAnnotation,
    ValueValidationError,
    _dump,
    _is_task_error_type,
    _lost_field,
    _node_runs_user_code,
    _scan_reserved_keys,
    _scan_wire_json,
    _validate_input,
    _validate_wire,
)


__all__ = [
    'END_SLICE_BYTES',
    'END_SLICE_UNIT_WEIGHT',
    'END_SLICE_VALUES',
    'EncodePlanCompiled',
    'NoEncodePlan',
    'NodeCodec',
    'compile_encode_plan',
    'encode_plan_of',
    'walk_refusal_text',
]


END_SLICE_VALUES: Final = 10_000
"""The value credits that one slice of the walk of a result spends. A value
that the walk writes costs one, so a slice writes on the order of a
millisecond of work."""

END_SLICE_BYTES: Final = 1 << 20
"""The bytes of text that one slice of the walk writes at most (a long
string is escaped in pieces of this size)."""

END_SLICE_UNIT_WEIGHT: Final = 50
"""The credits that a position handed to pydantic costs besides its own: a
unit is validated, dumped and read back, on the order of fifty times the work
of a plain value."""


type SchemaNode = dict[str, Any]
"""One node of a pydantic core schema."""

type NodeSpec = tuple[str, tuple[object, ...], 'NodeCodec | None']
"""One node of the plan, as ``core.build_encode_plan`` takes it: the kind,
the arguments of the kind, and the codec for a value that the kind does not
accept. Every kind has a codec except ``json_value``, which accepts or
refuses every value itself and never gives one to a codec."""


def _json_value_ref_prefix() -> str:
    """The text that every ``ref`` of the ``JsonValue`` definition starts
    with. The ref ends with the id of the alias object."""
    schema = cast(SchemaNode, TypeAdapter(JsonValue).core_schema)
    definitions = cast('list[SchemaNode]', schema['definitions'])
    ref = cast(str, definitions[0]['ref'])
    return ref.rsplit(':', 1)[0] + ':'


JSON_VALUE_REF_PREFIX: Final = _json_value_ref_prefix()
"""A ``definition-ref`` whose ``schema_ref`` starts with this is the
``JsonValue`` type."""

MAX_PLAN_NODES: Final = 5_000
"""The most nodes that one plan holds. A schema above it has no plan: the
compile reads the subtree of each node once, so its cost grows with the square
of this bound."""

_I64_MIN: Final = -(2**63)
_I64_MAX: Final = 2**63 - 1

_PLAIN_KEYS: Final = frozenset({'type', 'metadata', 'ref'})
"""The keys of a scalar node. ``metadata`` holds the data of the JSON
schema only."""

_LIST_KEYS: Final = _PLAIN_KEYS | {'items_schema'}
_TUPLE_KEYS: Final = _PLAIN_KEYS | {'items_schema', 'variadic_item_index'}
_DICT_KEYS: Final = _PLAIN_KEYS | {'keys_schema', 'values_schema'}
_NULLABLE_KEYS: Final = _PLAIN_KEYS | {'schema'}
_LITERAL_KEYS: Final = _PLAIN_KEYS | {'expected'}
_UNION_KEYS: Final = _PLAIN_KEYS | {'choices'}
_TAGGED_KEYS: Final = _PLAIN_KEYS | {
    'choices',
    'discriminator',
    'from_attributes',
    'strict',
}
_DEFINITION_REF_KEYS: Final = _PLAIN_KEYS | {'schema_ref'}
_DEFAULT_KEYS: Final = frozenset({'type', 'schema', 'default', 'metadata'})

_MODEL_KEYS: Final = _PLAIN_KEYS | {
    'cls',
    'schema',
    'config',
    'custom_init',
    'root_model',
    'generic_origin',
}
_MODEL_FIELDS_KEYS: Final = frozenset({
    'type',
    'fields',
    'model_name',
    'computed_fields',
    'extra_behavior',
    'metadata',
})
_MODEL_FIELD_KEYS: Final = frozenset({'type', 'schema', 'metadata'})
_DATACLASS_KEYS: Final = _PLAIN_KEYS | {
    'cls',
    'fields',
    'schema',
    'post_init',
    'frozen',
    'slots',
    'config',
    'generic_origin',
}
_DATACLASS_ARGS_KEYS: Final = frozenset({
    'type',
    'dataclass_name',
    'fields',
    'computed_fields',
    'collect_init_only',
    'metadata',
})
_DATACLASS_FIELD_KEYS: Final = frozenset({
    'type',
    'name',
    'schema',
    'kw_only',
    'init',
    'init_only',
    'metadata',
})

_CONFIG_KEYS: Final = frozenset({'title', 'frozen', 'validate_assignment'})
"""The config keys that change neither the validation nor the dump of a
record. ``extra_fields_behavior`` is allowed with ``ignore`` or ``forbid``."""

_QUIET_EXTRA_BEHAVIORS: Final = frozenset({'ignore', 'forbid'})

_PLAIN_SCALAR_KINDS: Final = ('bool', 'int', 'float', 'str')
"""The scalar node types that a scalar union and the direct kinds share."""

_CLASS_NODE_TYPES: Final = frozenset({'model', 'dataclass'})


@dataclass(frozen=True, slots=True)
class NoEncodePlan:
    """The type has no plan: the caller encodes by pydantic, as before.

    Attributes:
        reason: What stopped the compile. It names no value.
    """

    reason: str


@dataclass(frozen=True, slots=True)
class EncodePlanCompiled:
    """The plan of a type, as the core holds it.

    Attributes:
        plan: The plan of the core.
        node_count: The nodes of the plan.
    """

    plan: core.EncodePlan
    node_count: int


class _PlanRefused(Exception):
    """The compile found a shape that no plan can carry. Caught in
    ``compile_encode_plan``; it never leaves this module."""


class _NodeAdapter:
    """The three calls that the helpers of ``typed`` make on a
    ``TypeAdapter``, over the validator and the serializer of one core
    schema. The schema is the node of a position: it holds the same
    validation and dump as that position has inside its parent."""

    __slots__ = ('_serializer', '_validator')

    def __init__(self, schema: SchemaNode) -> None:
        self._validator = SchemaValidator(cast('Any', schema))
        self._serializer = SchemaSerializer(cast('Any', schema))

    def validate_python(self, value: object, *, strict: bool, extra: str) -> object:
        return self._validator.validate_python(
            value, strict=strict, extra=cast('Any', extra),
        )

    def dump_python(self, value: object, *, mode: str) -> object:
        return self._serializer.to_python(value, mode=mode)

    def validate_json(self, text: str | bytes, *, strict: bool) -> object:
        return self._validator.validate_json(text, strict=strict)


def _definitions_by_ref(schema: SchemaNode) -> dict[str, SchemaNode]:
    """The definitions of a schema with a ``definitions`` root, by ref."""
    if schema.get('type') != 'definitions':
        return {}
    listed = cast('list[SchemaNode]', schema['definitions'])
    return {cast(str, definition['ref']): definition for definition in listed}


def _fence_json_value_positions(value: object, schema: SchemaNode) -> None:
    """The fence of ``JsonValue`` (``typed._apply_json_value_fence``) on the
    value of one position, driven by the core schema of the position.

    The fence of ``typed`` reads the annotation of the whole result; a
    position of the plan has only a schema, and the schema names each
    ``JsonValue`` by its ref. The walk descends as the fence of ``typed``
    does: lists, tuples, dict values, a nullable, and the declared fields of
    a model or dataclass that ``value`` is an instance of (each class once
    on a path). It does not enter a union, as the fence of ``typed`` does
    not. A schema node of another kind ends the descent: the compile gives
    no plan to a type with a ``JsonValue`` below such a node.

    Raises:
        StrictJsonError: as ``typed._apply_json_value_fence``.
    """
    _fence_node(value, schema, _definitions_by_ref(schema), frozenset(), 0)


_FencePath = frozenset['type | tuple[str, int]']
"""What the descent of the fence has entered on its path: a class (each class
once), or a definition with the value it holds (the same object under the
same definition is a cycle of the data)."""


def _fence_node(
    value: object,
    node: SchemaNode,
    definitions: Mapping[str, SchemaNode],
    visited: _FencePath,
    depth: int,
) -> None:
    assert depth <= MAX_PLAN_NODES, 'the fence went deeper than the schema is'
    below = depth + 1
    match node.get('type'):
        case 'definitions' | 'default' | 'model-field' | 'dataclass-field':
            _fence_node(
                value, cast(SchemaNode, node['schema']), definitions, visited, below,
            )
        case 'nullable' if value is not None:
            _fence_node(
                value, cast(SchemaNode, node['schema']), definitions, visited, below,
            )
        case 'definition-ref':
            _fence_reference(value, node, definitions, visited, below)
        case 'list' if isinstance(value, list):
            for item in cast('list[object]', value):
                _fence_node(item, node['items_schema'], definitions, visited, below)
        case 'tuple' if isinstance(value, tuple):
            _fence_tuple(cast('tuple[object, ...]', value), node, definitions, visited, below)
        case 'dict' if isinstance(value, dict):
            for item in cast('dict[object, object]', value).values():
                _fence_node(item, node['values_schema'], definitions, visited, below)
        case 'model':
            _fence_model(value, node, definitions, visited, below)
        case 'dataclass':
            _fence_dataclass(value, node, definitions, visited, below)
        case _:
            return


def _fence_reference(
    value: object,
    node: SchemaNode,
    definitions: Mapping[str, SchemaNode],
    visited: _FencePath,
    depth: int,
) -> None:
    ref = cast(str, node['schema_ref'])
    if ref.startswith(JSON_VALUE_REF_PREFIX):
        _validate_json_native(value)
        return
    if value is None:
        return
    target = definitions.get(ref)
    assert target is not None, 'a definition-ref names no definition'
    entered = (ref, id(value))
    if entered in visited:
        return
    _fence_node(value, target, definitions, visited | {entered}, depth)


def _fence_tuple(
    value: tuple[object, ...],
    node: SchemaNode,
    definitions: Mapping[str, SchemaNode],
    visited: _FencePath,
    depth: int,
) -> None:
    items = cast('list[SchemaNode]', node['items_schema'])
    if node.get('variadic_item_index') == 0 and len(items) == 1:
        for item in value:
            _fence_node(item, items[0], definitions, visited, depth)
        return
    for item, item_schema in zip(value, items, strict=False):
        _fence_node(item, item_schema, definitions, visited, depth)


def _fence_model(
    value: object,
    node: SchemaNode,
    definitions: Mapping[str, SchemaNode],
    visited: _FencePath,
    depth: int,
) -> None:
    cls = cast(type, node['cls'])
    if cls in visited or not isinstance(value, cls):
        return
    body = node.get('schema')
    if not isinstance(body, dict) or not isinstance(body.get('fields'), dict):
        return
    fields = cast('dict[str, SchemaNode]', body['fields'])
    for name, field in fields.items():
        _fence_node(getattr(value, name), field, definitions, visited | {cls}, depth)


def _fence_dataclass(
    value: object,
    node: SchemaNode,
    definitions: Mapping[str, SchemaNode],
    visited: _FencePath,
    depth: int,
) -> None:
    cls = cast(type, node['cls'])
    if cls in visited or not isinstance(value, cls):
        return
    body = node.get('schema')
    if not isinstance(body, dict) or not isinstance(body.get('fields'), list):
        return
    fields = cast('list[SchemaNode]', body['fields'])
    for field in fields:
        name = cast(str, field['name'])
        if hasattr(value, name):
            _fence_node(getattr(value, name), field, definitions, visited | {cls}, depth)


class NodeCodec:
    """Pydantic for one position of the plan, for a value that the encoder
    does not write itself.

    ``encode`` does for this position what ``typed.encode_and_read_back``
    does for the whole value: the validation (when no record above holds the
    value, since pydantic does not validate the fields of an instance that it
    got), the dump, the scans, the read-back of the dump, and the lost-field
    check. It returns the dump, a value shaped like JSON, for the encoder to
    write.
    """

    __slots__ = (
        '_adapter',
        '_fences_json_value',
        '_holds_record',
        '_measured',
        '_schema',
        '_validates',
    )

    _FIELD_LABEL: Final = 'the value'
    """The name that the lost-field check gives a position below a record."""

    def __init__(
        self,
        schema: SchemaNode,
        *,
        validates: bool,
        measured: bool,
        holds_record: bool,
        fences_json_value: bool,
    ) -> None:
        self._schema = schema
        self._fences_json_value = fences_json_value
        self._validates = validates
        self._measured = measured
        self._holds_record = holds_record
        self._adapter: _NodeAdapter | None = None

    def encode(self, value: object, spans: ExcludedSpans) -> Json:
        """The dump of ``value`` at this position, checked.

        ``spans`` brackets the walks of horsies when this position can run
        task code (``measured``); the encoder holds a span open around a
        position that cannot, so this must not open one then.

        Raises:
            StrictJsonError: as ``typed.encode_value``.
            ValueValidationError: as ``typed.encode_value``, or when a
                reader cannot get the value back.
        """
        within = spans if self._measured else NO_EXCLUDED_SPANS
        adapter = cast('TypeAdapter[Any]', self._adapter_of())
        if self._fences_json_value:
            with within.excluded():
                _fence_json_value_positions(value, self._schema)
        held = value
        if self._validates:
            held = _validate_input(adapter, value, ())
        dumped = cast(Json, _dump(adapter, held, 'json', ()))
        with within.excluded():
            key_holds_replacement = _scan_wire_json(dumped, ())
        if key_holds_replacement:
            # The second dump can run task code (a serializer): it runs
            # outside the span, as in ``typed._scan_dumped_wire``.
            dumped_python = _dump(adapter, held, 'python', ())
            with within.excluded():
                _ = _scan_wire_json(dumped_python, ())
        with within.excluded():
            _scan_reserved_keys(dumped)
        decoded = _validate_wire(adapter, dumped, (), within)
        # Below a record, the earlier path compares every leaf of the value
        # with its read-back (``_lost_field`` with a compared field): a list
        # that reads back as a tuple, a changed length or key set, a
        # ``bool`` that reads back as an ``int``. The same comparison runs on
        # this position, so a value that the walk does not write itself is
        # refused as it is refused below its record.
        below_record = not self._validates
        if self._holds_record or below_record:
            lost = _lost_field(
                held,
                decoded,
                0,
                compared_field=self._FIELD_LABEL if below_record else None,
            )
            if lost is not None:
                raise ValueValidationError(lost)
        return dumped

    @property
    def fences_json_value(self) -> bool:
        """Whether ``encode`` runs the fence of ``JsonValue`` first."""
        return self._fences_json_value

    @property
    def measured(self) -> bool:
        """Whether the position can run task code (a validator, a serializer,
        a hook). The encoder closes the span of horsies around such a
        position."""
        return self._measured

    def _adapter_of(self) -> _NodeAdapter:
        if self._adapter is None:
            self._adapter = _NodeAdapter(self._schema)
        return self._adapter


def _is_reserved_name(name: str) -> bool:
    return name == _RESERVED_DISCRIMINATOR or name.startswith(_RESERVED_KEY_PREFIXES)


def _only_keys(node: SchemaNode, allowed: frozenset[str]) -> bool:
    return all(key in allowed for key in node)


def _children(node: SchemaNode) -> Iterator[object]:
    """The values of a node that can hold schemas: not the data keys."""
    for key, value in node.items():
        if key not in SCHEMA_VALUE_KEYS:
            yield value


class _Compiler:
    """The compile of one core schema into the nodes of a plan."""

    def __init__(self, definitions: Mapping[str, SchemaNode]) -> None:
        self._definitions = definitions
        self._nodes: list[NodeSpec | None] = []
        self._by_ref: dict[tuple[str, bool], int] = {}

    def nodes(self) -> list[NodeSpec]:
        return [
            spec if spec is not None else self._unfinished()
            for spec in self._nodes
        ]

    @staticmethod
    def _unfinished() -> NodeSpec:
        raise _PlanRefused('a node was left unfinished')

    def node(self, schema: SchemaNode, *, under_record: bool) -> int:
        """The index of the node for ``schema``. ``under_record`` is true
        when a record above holds the value: pydantic validates nothing
        below an instance of a model or a dataclass."""
        if len(self._nodes) >= MAX_PLAN_NODES:
            raise _PlanRefused(f'the plan holds more than {MAX_PLAN_NODES} nodes')
        if schema.get('type') == 'definition-ref':
            return self._reference(schema, under_record)
        index = len(self._nodes)
        self._nodes.append(None)
        self._nodes[index] = self._build(schema, under_record)
        return index

    def _reference(self, schema: SchemaNode, under_record: bool) -> int:
        ref = cast(str, schema['schema_ref'])
        if ref.startswith(JSON_VALUE_REF_PREFIX):
            index = len(self._nodes)
            self._nodes.append(self._spec('json_value', (), None))
            return index
        key = (ref, under_record)
        known = self._by_ref.get(key)
        if known is not None:
            return known
        target = self._definitions.get(ref)
        if target is None:
            raise _PlanRefused('a definition-ref names no definition')
        index = len(self._nodes)
        self._by_ref[key] = index
        self._nodes.append(None)
        self._nodes[index] = self._build(target, under_record)
        return index

    @staticmethod
    def _spec(
        kind: str,
        args: tuple[object, ...],
        codec: NodeCodec | None,
    ) -> NodeSpec:
        return (kind, args, codec)

    def _codec(self, schema: SchemaNode, under_record: bool) -> NodeCodec:
        """The codec of a position, for a value that the encoder does not
        write itself. A position with a ``JsonValue`` inside runs the fence
        of ``JsonValue`` first (``_fence_json_value_positions``), as the
        encode of ``typed`` does for the whole result."""
        unit_schema = self._unit_schema(schema)
        reachable = list(self._reachable(self._unit_body(schema)))
        return NodeCodec(
            unit_schema,
            validates=not under_record,
            measured=any(
                isinstance(node.get('type'), str) and _node_runs_user_code(node)
                for node in reachable
            ),
            holds_record=any(
                node.get('type') in _CLASS_NODE_TYPES for node in reachable
            ),
            fences_json_value=any(
                self._is_json_value_reference(node) for node in reachable
            ),
        )

    @staticmethod
    def _is_json_value_reference(node: SchemaNode) -> bool:
        return node.get('type') == 'definition-ref' and cast(
            str, node['schema_ref'],
        ).startswith(JSON_VALUE_REF_PREFIX)

    def _unit_body(self, schema: SchemaNode) -> SchemaNode:
        """The node of a position that its validator and serializer are
        built from: a node that has a definition is built through its
        reference, so the ref is not defined twice."""
        ref = schema.get('ref')
        if isinstance(ref, str) and ref in self._definitions:
            return {'type': 'definition-ref', 'schema_ref': ref}
        return schema

    def _unit_schema(self, schema: SchemaNode) -> SchemaNode:
        """The schema that a validator and a serializer of this position are
        built from. A node with a reference inside it carries the
        definitions. The nodes that the position reaches are those of
        ``_unit_body`` and the definitions that its references name, not all
        the definitions that the schema carries."""
        body = self._unit_body(schema)
        if not self._definitions:
            return body
        if body is schema and not any(
            node.get('type') == 'definition-ref' for node in self._walk(schema)
        ):
            return body
        return {
            'type': 'definitions',
            'schema': body,
            'definitions': list(self._definitions.values()),
        }

    def _walk(self, schema: SchemaNode) -> Iterator[SchemaNode]:
        """The nodes below ``schema`` that are inside it: no definition."""
        stack: list[object] = [schema]
        seen: set[int] = set()
        while stack:
            item = stack.pop()
            if isinstance(item, (list, tuple)):
                stack.extend(cast('list[object]', item))
                continue
            if not isinstance(item, dict):
                continue
            node = cast(SchemaNode, item)
            if id(node) in seen:
                continue
            seen.add(id(node))
            if isinstance(node.get('type'), str):
                yield node
            stack.extend(_children(node))

    def _reachable(self, schema: SchemaNode) -> Iterator[SchemaNode]:
        """The nodes below ``schema``, and the nodes of each definition that
        a reference reaches."""
        followed: set[str] = set()
        pending: list[SchemaNode] = [schema]
        while pending:
            root = pending.pop()
            for node in self._walk(root):
                yield node
                if node.get('type') == 'definition-ref':
                    ref = cast(str, node['schema_ref'])
                    target = self._definitions.get(ref)
                    if target is not None and ref not in followed:
                        followed.add(ref)
                        pending.append(target)

    def _unit(self, schema: SchemaNode, under_record: bool) -> NodeSpec:
        codec = self._codec(schema, under_record)
        if codec.fences_json_value:
            # A fence by schema exists for the shapes of a direct node only:
            # a unit can hold a wrapper that changes what it dumps.
            raise _PlanRefused('a unit holds a JsonValue position')
        return self._spec('unit', (), codec)

    def _direct(
        self,
        kind: str,
        args: tuple[object, ...],
        schema: SchemaNode,
        under_record: bool,
    ) -> NodeSpec:
        return self._spec(kind, args, self._codec(schema, under_record))

    def _build(self, schema: SchemaNode, under_record: bool) -> NodeSpec:
        node_type = schema.get('type')
        match node_type:
            case 'none' | 'bool' | 'int' | 'float' | 'str' if _only_keys(
                schema, _PLAIN_KEYS,
            ):
                return self._direct(cast(str, node_type), (), schema, under_record)
            case 'list' if _only_keys(schema, _LIST_KEYS) and 'items_schema' in schema:
                item = self.node(schema['items_schema'], under_record=under_record)
                return self._direct('list', (item,), schema, under_record)
            case 'tuple' if _only_keys(schema, _TUPLE_KEYS):
                return self._tuple(schema, under_record)
            case 'dict' if _only_keys(schema, _DICT_KEYS) and self._plain_str_keys(
                schema,
            ):
                value = self.node(schema['values_schema'], under_record=under_record)
                return self._direct('dict', (value,), schema, under_record)
            case 'nullable' if _only_keys(schema, _NULLABLE_KEYS):
                inner = self.node(schema['schema'], under_record=under_record)
                return self._direct('nullable', (inner,), schema, under_record)
            case 'literal' if _only_keys(schema, _LITERAL_KEYS):
                return self._literal(schema, under_record)
            case 'union' if _only_keys(schema, _UNION_KEYS):
                return self._scalar_union(schema, under_record)
            case 'tagged-union' if _only_keys(schema, _TAGGED_KEYS):
                return self._tagged(schema, under_record)
            case 'model' | 'dataclass':
                return self._record(schema, under_record)
            case _:
                return self._unit(schema, under_record)

    @staticmethod
    def _plain_str_keys(schema: SchemaNode) -> bool:
        keys = schema.get('keys_schema')
        return (
            isinstance(keys, dict)
            and cast(SchemaNode, keys).get('type') == 'str'
            and _only_keys(cast(SchemaNode, keys), _PLAIN_KEYS)
            and 'values_schema' in schema
        )

    def _tuple(self, schema: SchemaNode, under_record: bool) -> NodeSpec:
        items = schema.get('items_schema')
        if not isinstance(items, list):
            return self._unit(schema, under_record)
        item_schemas = cast('list[SchemaNode]', items)
        match schema.get('variadic_item_index'):
            case None:
                children = tuple(
                    self.node(item, under_record=under_record)
                    for item in item_schemas
                )
                return self._direct('tuple', children, schema, under_record)
            case 0 if len(item_schemas) == 1:
                child = self.node(item_schemas[0], under_record=under_record)
                return self._direct('tuple_variadic', (child,), schema, under_record)
            case _:
                return self._unit(schema, under_record)

    def _literal(self, schema: SchemaNode, under_record: bool) -> NodeSpec:
        expected = schema.get('expected')
        if not isinstance(expected, list) or not expected:
            return self._unit(schema, under_record)
        values = cast('list[object]', expected)
        if not all(_is_plain_literal(value) for value in values):
            return self._unit(schema, under_record)
        return self._direct('literal', tuple(values), schema, under_record)

    def _scalar_union(self, schema: SchemaNode, under_record: bool) -> NodeSpec:
        choices = schema.get('choices')
        if not isinstance(choices, list) or not choices:
            return self._unit(schema, under_record)
        names: list[str] = []
        for choice in cast('list[object]', choices):
            if not isinstance(choice, dict):
                return self._unit(schema, under_record)
            member = cast(SchemaNode, choice)
            member_type = member.get('type')
            if (
                member_type not in _PLAIN_SCALAR_KINDS
                or not _only_keys(member, _PLAIN_KEYS)
                or member_type in names
            ):
                return self._unit(schema, under_record)
            names.append(cast(str, member_type))
        return self._direct('scalar_union', tuple(names), schema, under_record)

    def _tagged(self, schema: SchemaNode, under_record: bool) -> NodeSpec:
        discriminator = schema.get('discriminator')
        choices = schema.get('choices')
        if not isinstance(discriminator, str) or not isinstance(choices, dict):
            return self._unit(schema, under_record)
        tagged: dict[int, list[object]] = {}
        for tag, choice in cast('dict[object, SchemaNode]', choices).items():
            if not _is_plain_literal(tag):
                return self._unit(schema, under_record)
            index = self.node(choice, under_record=under_record)
            tagged.setdefault(index, []).append(tag)
        entries: list[tuple[object, int, int, tuple[object, ...]]] = []
        for index, tags in tagged.items():
            entry = self._tagged_entry(index, discriminator, tags)
            if entry is None:
                return self._unit(schema, under_record)
            entries.append(entry)
        return self._direct(
            'tagged', (tuple(entries),), schema, under_record,
        )

    def _tagged_entry(
        self,
        index: int,
        discriminator: str,
        tags: list[object],
    ) -> tuple[object, int, int, tuple[object, ...]] | None:
        """The class, the record node, the position of the discriminator
        among the fields of the record, and the tags of one choice. None when
        the choice is not a walkable record whose discriminator field is a
        literal node that holds exactly the tags of the choice: the walk
        takes the choice by the tag of the value, and the literal node of the
        record must then hold that tag, so a tag of the choice that the
        literal does not hold (or a value of the literal that no tag maps to
        the choice) is a shape that the walk does not carry."""
        spec = self._nodes[index]
        if spec is None or spec[0] != 'record':
            return None
        cls, _access, fields = cast(
            'tuple[object, str, tuple[tuple[str, int], ...]]', spec[1],
        )
        for position, (name, field_index) in enumerate(fields):
            if name != discriminator:
                continue
            field_spec = self._nodes[field_index]
            if field_spec is None or field_spec[0] != 'literal':
                return None
            literal_values = cast('tuple[object, ...]', field_spec[1])
            tags_in_literal = all(
                any(_same_literal(tag, value) for value in literal_values)
                for tag in tags
            )
            literal_in_tags = all(
                any(_same_literal(value, tag) for tag in tags)
                for value in literal_values
            )
            if not (tags_in_literal and literal_in_tags):
                return None
            return (cls, index, position, tuple(tags))
        return None

    def _record(self, schema: SchemaNode, under_record: bool) -> NodeSpec:
        fields = self._record_fields(schema)
        if fields is None:
            return self._unit(schema, under_record)
        cls, access, declared = fields
        children: list[tuple[str, int]] = []
        for name, field_schema in declared:
            if not self._context_free(field_schema):
                return self._unit(schema, under_record)
            children.append((name, self.node(field_schema, under_record=True)))
        return self._direct(
            'record', (cls, access, tuple(children)), schema, under_record,
        )

    def _record_fields(
        self,
        schema: SchemaNode,
    ) -> tuple[type, str, list[tuple[str, SchemaNode]]] | None:
        """The class, the way to read its fields, and the declared fields
        (name and schema, in dump order) of a walkable record; None when the
        record has a hook, a wrapper or a key that the plan does not know."""
        match schema.get('type'):
            case 'model':
                parsed = self._model_fields(schema)
            case 'dataclass':
                parsed = self._dataclass_fields(schema)
            case _:
                return None
        if parsed is None:
            return None
        cls, access, declared = parsed
        if any(_is_reserved_name(name) for name, _ in declared):
            return None
        if not _class_reads_plainly(cls, access, [name for name, _ in declared]):
            return None
        return (cls, access, declared)

    def _model_fields(
        self,
        schema: SchemaNode,
    ) -> tuple[type, str, list[tuple[str, SchemaNode]]] | None:
        cls = schema.get('cls')
        inner = schema.get('schema')
        if (
            not _only_keys(schema, _MODEL_KEYS)
            or not isinstance(cls, type)
            or schema.get('custom_init')
            or schema.get('root_model')
            or not _config_is_quiet(schema.get('config'))
            or not isinstance(inner, dict)
        ):
            return None
        body = cast(SchemaNode, inner)
        fields = body.get('fields')
        if (
            body.get('type') != 'model-fields'
            or not _only_keys(body, _MODEL_FIELDS_KEYS)
            or body.get('computed_fields')
            or body.get('extra_behavior', 'ignore') not in _QUIET_EXTRA_BEHAVIORS
            or not isinstance(fields, dict)
        ):
            return None
        declared: list[tuple[str, SchemaNode]] = []
        for name, field in cast('dict[str, SchemaNode]', fields).items():
            inner_schema = _unwrapped_field(field, _MODEL_FIELD_KEYS, 'model-field')
            if inner_schema is None:
                return None
            declared.append((name, inner_schema))
        return (cls, 'dict', declared)

    def _dataclass_fields(
        self,
        schema: SchemaNode,
    ) -> tuple[type, str, list[tuple[str, SchemaNode]]] | None:
        cls = schema.get('cls')
        inner = schema.get('schema')
        if (
            not _only_keys(schema, _DATACLASS_KEYS)
            or not isinstance(cls, type)
            or schema.get('post_init')
            or not _config_is_quiet(schema.get('config'))
            or not isinstance(inner, dict)
        ):
            return None
        body = cast(SchemaNode, inner)
        fields = body.get('fields')
        if (
            body.get('type') != 'dataclass-args'
            or not _only_keys(body, _DATACLASS_ARGS_KEYS)
            or body.get('computed_fields')
            or body.get('collect_init_only')
            or not isinstance(fields, list)
        ):
            return None
        declared: list[tuple[str, SchemaNode]] = []
        for field in cast('list[SchemaNode]', fields):
            name = field.get('name')
            inner_schema = _unwrapped_field(
                field, _DATACLASS_FIELD_KEYS, 'dataclass-field',
            )
            if (
                not isinstance(name, str)
                or inner_schema is None
                or field.get('init', True) is not True
                or field.get('init_only')
            ):
                return None
            declared.append((name, inner_schema))
        access = 'slots' if schema.get('slots') else 'dict'
        return (cls, access, declared)

    def _context_free(self, schema: SchemaNode) -> bool:
        """Whether the schema of a field holds no wrapper that reads the
        field it sits in: a validator or a serializer function outside a
        nested class. The check of such a function can use the name of the
        field and its siblings, so it must not run on a position alone."""
        followed: set[str] = set()
        pending: list[SchemaNode] = [schema]
        while pending:
            root = pending.pop()
            stack: list[object] = [root]
            while stack:
                item = stack.pop()
                if isinstance(item, (list, tuple)):
                    stack.extend(cast('list[object]', item))
                    continue
                if not isinstance(item, dict):
                    continue
                node = cast(SchemaNode, item)
                node_type = node.get('type')
                if not isinstance(node_type, str):
                    stack.extend(_children(node))
                    continue
                if node_type.startswith('function-'):
                    return False
                if node_type in _CLASS_NODE_TYPES:
                    continue
                if 'serialization' in node:
                    return False
                if node_type == 'definition-ref':
                    ref = cast(str, node['schema_ref'])
                    target = self._definitions.get(ref)
                    if target is not None and ref not in followed:
                        followed.add(ref)
                        pending.append(target)
                stack.extend(_children(node))
        return True


def _is_plain_literal(value: object) -> bool:
    match value:
        case bool():
            return type(value) is bool
        case int():
            return type(value) is int and _I64_MIN <= value <= _I64_MAX
        case str():
            return type(value) is str
        case _:
            return False


def _same_literal(left: object, right: object) -> bool:
    return type(left) is type(right) and left == right


def _config_is_quiet(config: object) -> bool:
    if config is None:
        return True
    if not isinstance(config, dict):
        return False
    settings = cast('dict[str, object]', config)
    return all(
        key in _CONFIG_KEYS
        or (
            key == 'extra_fields_behavior'
            and settings[key] in _QUIET_EXTRA_BEHAVIORS
        )
        for key in settings
    )


def _unwrapped_field(
    field: SchemaNode,
    allowed: frozenset[str],
    field_type: str,
) -> SchemaNode | None:
    """The schema of a field with the default wrapper taken off, or None when
    the field has an alias, an exclusion, or any other key outside
    ``allowed``."""
    if field.get('type') != field_type or not _only_keys(field, allowed):
        return None
    inner = field.get('schema')
    if not isinstance(inner, dict):
        return None
    schema = cast(SchemaNode, inner)
    if schema.get('type') != 'default':
        return schema
    if not _only_keys(schema, _DEFAULT_KEYS):
        return None
    wrapped = schema.get('schema')
    return cast(SchemaNode, wrapped) if isinstance(wrapped, dict) else None


def _class_reads_plainly(cls: type, access: str, names: list[str]) -> bool:
    """Whether the fields of an instance of ``cls`` are read, as pydantic
    reads them, from the instance dict (access ``dict``) or from the slots
    (access ``slots``), with no descriptor or hook of the class between."""
    if cls.__getattribute__ is not object.__getattribute__:
        return False
    missing = object()
    for name in names:
        attribute = inspect.getattr_static(cls, name, missing)
        match access:
            case 'slots':
                if type(attribute) is not types.MemberDescriptorType:
                    return False
            case 'dict':
                if attribute is not missing and hasattr(type(attribute), '__get__'):
                    return False
            case _:
                return False
    return True


def _definitions_of(schema: SchemaNode) -> tuple[SchemaNode, dict[str, SchemaNode]]:
    """The root node of a core schema and its definitions by ref."""
    if schema.get('type') != 'definitions':
        return schema, {}
    definitions = cast('list[SchemaNode]', schema['definitions'])
    return (
        cast(SchemaNode, schema['schema']),
        {cast(str, definition['ref']): definition for definition in definitions},
    )


def walk_refusal_text(refused: core.WalkRefused) -> str:
    """The text of a refusal of the encoder: the first position that fails,
    and why. It holds no value of the result. The code of the refusal is
    ``WORKER_SERIALIZATION_ERROR``."""
    match refused.reason:
        case 'TOO_DEEP':
            detail = f'value is nested deeper than {MAX_TYPED_JSON_DEPTH} levels'
        case 'NON_FINITE_FLOAT':
            detail = 'non-RFC-8259 float: NaN or infinity'
        case 'LONE_SURROGATE':
            detail = 'JSON string holds a lone surrogate'
        case 'RESERVED_KEY':
            detail = (
                'dict key is in the reserved namespace of the engine '
                "('__h_', '__horsies_', '__builtin_task_code__')"
            )
        case 'INTEGER_DIGITS':
            detail = 'integer has more digits than the interpreter writes'
        case 'NOT_JSON_NATIVE':
            detail = 'non-JSON-native value at a JsonValue position'
        case 'MISSING_FIELD':
            detail = 'a declared field of the record is missing'
        case 'CHANGED_WHILE_WALKED':
            detail = 'a list changed its length while the result was encoded'
        case _ as unreachable:
            assert_never(unreachable)
    return f'result value at {refused.position}: {detail}'


def compile_encode_plan(
    ok_type: TypeAnnotation,
) -> EncodePlanCompiled | NoEncodePlan:
    """The plan of ``ok_type``, or the reason that it has none.

    A type has no plan when its root is a unit (the whole result goes
    through pydantic anyway), when it is ``TaskError``, or when the schema
    holds a shape that the plan cannot carry. Reads the core schema once.
    """
    if _is_task_error_type(ok_type):
        return NoEncodePlan('the type is TaskError')
    schema = cast(SchemaNode, TypeAdapter(ok_type).core_schema)
    root, definitions = _definitions_of(schema)
    compiler = _Compiler(definitions)
    try:
        root_index = compiler.node(root, under_record=False)
        nodes = compiler.nodes()
    except _PlanRefused as refusal:
        return NoEncodePlan(str(refusal))
    if nodes[root_index][0] == 'unit':
        return NoEncodePlan('the root of the type is a unit')
    return EncodePlanCompiled(
        plan=core.build_encode_plan(nodes, root_index),
        node_count=len(nodes),
    )


_plan_cache: dict[Any, EncodePlanCompiled | NoEncodePlan] = {}


def encode_plan_of(ok_type: TypeAnnotation) -> EncodePlanCompiled | NoEncodePlan:
    """``compile_encode_plan``, cached by type. An unhashable annotation skips
    the cache."""
    try:
        cached = _plan_cache.get(ok_type)
    except TypeError:
        return compile_encode_plan(ok_type)
    if cached is None:
        cached = compile_encode_plan(ok_type)
        _plan_cache[ok_type] = cached
    return cached
