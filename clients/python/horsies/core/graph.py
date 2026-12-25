"""Graph blueprint runtime compiler matching core GraphBlueprintData v1."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import dataclasses
import itertools
import json
from collections.abc import Collection, Mapping, Sequence
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, Protocol, TypeIs, cast

from horsies.core.bridge_dict import BridgeDict
from horsies._catalog.defaults import GRAPH_BLUEPRINT_DATA_VERSION
from horsies._class_markers import signal_match_key_rule_of, signal_name_of
from horsies._sites import SourceSite, caller_site
from horsies.core.deadline_scope import deadline_first_attempt_only
from horsies.core.run_limit_key import limit_key_field, limit_key_json
from horsies._outcomes import Err
from horsies._reasons import HorsiesDefect
from horsies.core.graph_mistake import GraphBuildMistake, GraphBuildMistakeCode
from horsies._runs import Origin, SentByCaller
from horsies.core.codec import (
    NodeBindingPlaceholder,
    encode_value,
    to_json_native,
    undeclared_member,
)
from horsies.core.codec_failures import MemberNotInType

if TYPE_CHECKING:
    from horsies._context import GraphChildNode, GraphEnd, Join, Node, SignalWaitNode, WorkNode
    from horsies._definitions import (
        AnyPublishedValue,
        Deadline,
        EndHook,
        KeyedRunLimit,
        Queue,
        RunLimit,
        Task,
        WorkflowDefinition,
    )

_EPOCH: Final[datetime] = datetime(1970, 1, 1, tzinfo=timezone.utc)

_BUILDER_IDS: Final[itertools.count[int]] = itertools.count(1)
"""The identity of each builder run in this process. `id()` of a run's state is not an identity: CPython gives the id of
a freed state to the next state, so a node of an earlier run would pass as a node of the new run."""


def _timedelta_to_micros(td: timedelta) -> int:
    return (td.days * 86_400 + td.seconds) * 1_000_000 + td.microseconds


# SAFETY: `value` is a field of a user value of any type; `to_json_native` accepts any value and returns an error for one that cannot cross the wire.
def _native_or_defect(value: object, field: str) -> object:
    """The JSON-native form of an input field of a node. A value that cannot cross the wire is a graph builder mistake."""
    native = to_json_native(value)
    if isinstance(native, Err):
        raise HorsiesDefect('GraphBuilder', f'the input field {field!r} of a node cannot be encoded: {native.error.message}')
    return native.value


# SAFETY: `value` is the input of a node, a user value of any type; `encode_value` accepts any value and returns an error for one that cannot cross the wire.
def _encoded_or_defect(value: object, what: str) -> bytes:
    """The wire bytes of the input of a node. A value that cannot cross the wire is a graph builder mistake."""
    encoded = encode_value(value)
    if isinstance(encoded, Err):
        raise HorsiesDefect('GraphBuilder', f'{what} of a node cannot be encoded: {encoded.error.message}')
    return encoded.value


def _encode_timer(until: timedelta | datetime) -> BridgeDict:
    if isinstance(until, timedelta):
        return {'AFTER_DURATION': {'duration_micros': _timedelta_to_micros(until)}}
    if until.tzinfo is None or until.utcoffset() is None:
        raise HorsiesDefect('GraphBuilder', 'graph timer datetime must be timezone-aware')
    utc_dt = until.astimezone(timezone.utc)
    iso = utc_dt.strftime('%Y-%m-%dT%H:%M:%S.%fZ')
    return {'UNTIL': {'instant': iso}}


_NODE_PRIORITY_CARRIED_MINIMUM: Final = -32_768
_NODE_PRIORITY_CARRIED_MAXIMUM: Final = 32_767
"""The whole numbers that the blueprint carries as the priority of a node: the 16-bit signed integer that the core reads.
The core judges the bound of a priority (1 to 100)."""


def _node_priority(node_id: str, priority: int | None) -> int | None:
    """The priority of a node as the blueprint carries it: `None` for a node that names none. A value that the blueprint
    cannot carry is a `HorsiesDefect`."""
    if priority is not None and (
        type(priority) is not int or not _NODE_PRIORITY_CARRIED_MINIMUM <= priority <= _NODE_PRIORITY_CARRIED_MAXIMUM
    ):
        raise HorsiesDefect('GraphBuilder', f'the priority of the node {node_id!r} is {priority!r}, not 1 to 100')
    return priority


def _encode_task_deadline(deadline: Deadline | None) -> BridgeDict | None:
    if deadline is None:
        return None
    scope = 'BEFORE_FIRST_ATTEMPT' if deadline_first_attempt_only(deadline, 'GraphBuilder') else 'BEFORE_EVERY_ATTEMPT'
    start_by = deadline._start_by
    if isinstance(start_by, timedelta):
        return {'AFTER_DUE': {'micros': max(0, _timedelta_to_micros(start_by)), 'scope': scope}}
    if start_by.tzinfo is None or start_by.utcoffset() is None:
        raise HorsiesDefect('GraphBuilder', 'graph task deadline datetime must be timezone-aware')
    iso = start_by.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%fZ')
    return {'AT': {'instant': iso, 'scope': scope}}


def _encode_child_deadline(deadline: timedelta | None) -> object:
    if deadline is None:
        return 'OF_VERSION'
    return {'AFTER_DUE': {'micros': max(0, _timedelta_to_micros(deadline))}}


def _encode_hooks(hooks: Sequence[EndHook]) -> list[BridgeDict]:
    from horsies._definitions import AnyWorkflow

    out: list[BridgeDict] = []
    for hook in hooks:
        match hook._kind:
            case 'TASK':
                if hook._deadline is None:
                    dl: str | dict[str, dict[str, int]] = 'NO_DEADLINE'
                else:
                    us = _timedelta_to_micros(hook._deadline)
                    dl = {'AFTER_END': {'micros': max(0, us)}}
                out.append({'TASK': {'task_name': hook._target.name, 'deadline': dl}})
            case 'WORKFLOW_VERSION':
                target = hook._target
                if not isinstance(target, AnyWorkflow):
                    raise HorsiesDefect('end_hook', f'a workflow end hook names {type(target).__name__}, which is no workflow')
                out.append({'WORKFLOW_VERSION': {'workflow_name': target.name, 'version': target.version}})
            case other:
                raise HorsiesDefect('end_hook', f'the end hook has the kind {other!r}, which this client does not know')
    return out


_LARGEST_BLUEPRINT_QUORUM: Final[int] = 65_535
"""The largest quorum that the blueprint holds: `min_met` is an unsigned number of 16 bits."""


def _encode_join_rule(join: Join) -> object:
    from horsies._context import AllOf, AnyOf, QuorumOf

    if isinstance(join, AllOf):
        return 'ALL_OF'
    if isinstance(join, AnyOf):
        return 'ANY_OF'
    if isinstance(join, QuorumOf):
        # A quorum outside the numbers of the blueprint is the nearest one: the check refuses it with the code of the quorum.
        return {'QUORUM_OF': {'min_met': min(max(join._min_completed, 0), _LARGEST_BLUEPRINT_QUORUM)}}
    raise HorsiesDefect('GraphBuilder', f'unknown Join subclass {type(join).__name__}')


class _PydanticModel(Protocol):
    """The part of a pydantic model that the graph builder uses."""

    model_fields: ClassVar[Collection[str]]


def _is_pydantic_instance(val: object) -> TypeIs[_PydanticModel]:
    return not isinstance(val, type) and hasattr(type(val), 'model_fields') and hasattr(type(val), 'model_validate')


# SAFETY: `input_val` is the input of a node, a user value of any type; the checks below read fields only from a mapping, a dataclass or a pydantic instance and give `None` for the rest.
def is_whole_value_input(static_json: str | None, bindings: list[BridgeDict]) -> bool:
    """The one whole-value rule shared by Python, TypeScript and Rust graph builders:
    no static input, and exactly one binding which is a NODE_VALUE binding with an empty field."""
    if static_json is not None or len(bindings) != 1:
        return False
    node_value = bindings[0].get('NODE_VALUE')
    if not isinstance(node_value, dict):
        return False
    # SAFETY: a `NODE_VALUE` binding is a JSON object with string keys (the `BridgeDict` form of the bridge); `dict` narrows it to unknown key and value types.
    node_value_fields = cast('BridgeDict', node_value)
    return node_value_fields.get('field') == ''


# SAFETY: `input_val` is the input of a node, a user value of any type; the function reads fields only from a mapping, a dataclass or a pydantic instance, and returns `None` for the rest.
def _extract_top_level_fields(input_val: object) -> BridgeDict | None:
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


@dataclasses.dataclass(frozen=True, slots=True)
class NodeTarget:
    """What one node of a graph blueprint targets, for the host checks that read the blueprint."""

    node_id: str
    kind: Literal['TASK', 'WORKFLOW']
    target_name: str
    target_version: int | None
    has_waits: bool
    has_bindings: bool
    static_json: str | None
    input_value: object
    input_type: object
    end_hooks: tuple[EndHook, ...]
    site: SourceSite | None
    """The call of the builder that made the node."""


class GraphBuildState:
    """Mutable state behind one `GraphBuilder` invocation."""

    __slots__ = (
        'builder_id',
        'origin',
        'root_origin',
        'nodes',
        'step_by_node_id',
        'node_targets',
        'node_sites',
        'final_end',
    )
    builder_id: int
    origin: Origin
    root_origin: Origin
    nodes: list[BridgeDict]
    step_by_node_id: dict[str, int]
    node_targets: list[NodeTarget]
    node_sites: dict[int, SourceSite | None]
    final_end: BridgeDict | None

    def __init__(self, *, origin: Origin | None = None, root_origin: Origin | None = None) -> None:
        self.builder_id = next(_BUILDER_IDS)
        self.origin = origin if origin is not None else SentByCaller()
        self.root_origin = root_origin if root_origin is not None else SentByCaller()
        self.nodes = []
        self.step_by_node_id = {}
        self.node_targets = []
        self.node_sites = {}
        self.final_end = None

    def _next_step_seq(self) -> int:
        return len(self.nodes) + 1

    def _check_node_owner(self, node: Node) -> int:
        if node._builder_id != self.builder_id:
            raise GraphBuildMistake(
                'GraphBuilder',
                GraphBuildMistakeCode.NODE_OF_ANOTHER_BUILDER,
                f'node {node.id!r} belongs to another GraphBuilder',
            )
        return node._step_seq

    def _compile_join_tree(self, join: Join) -> BridgeDict:
        from horsies._context import Ended, Node

        encoded_members: list[BridgeDict] = []
        for member in join._members:
            if isinstance(member, Node):
                seq = self._check_node_owner(member)
                encoded_members.append({'STEP': {'from_step_seq': seq, 'allow_failure': False}})
            elif isinstance(member, Ended):
                seq = self._check_node_owner(member._node)
                encoded_members.append({'STEP': {'from_step_seq': seq, 'allow_failure': True}})
            else:
                encoded_members.append({'JOIN': self._compile_join_tree(member)})
        return {'rule': _encode_join_rule(join), 'members': encoded_members}

    def _compile_waits_for(self, join: Join | None) -> BridgeDict | None:
        if join is None:
            return None
        return self._compile_join_tree(join)

    def _compile_input_and_bindings(
        self,
        # SAFETY: the input of a node is a user value of any type; `_compile_input_and_bindings` reads fields only from a mapping, a dataclass or a pydantic instance, and `encode_value` refuses a value that cannot cross the wire.
        input_val: object,
        run_limit: RunLimit | KeyedRunLimit | None,
    ) -> tuple[str | None, list[BridgeDict], str | None, str | None]:
        """The static input JSON and the bindings of a node, and, for a target whose run limit is keyed by an input
        field, the key field and the plain canonical JSON of the key value that the limit's key function gives for the
        node's input (the bytes that a send of the input carries). The core refuses a key field that a node binds
        (`RUN_LIMIT_FIELD_IS_NODE_REFERENCE`): such a node gives no key value."""
        from horsies._definitions import KeyedRunLimit

        keyed = run_limit if isinstance(run_limit, KeyedRunLimit) and run_limit._scope == 'INPUT_FIELD' else None
        key_field = limit_key_field(keyed, 'GraphBuilder') if keyed is not None else None

        undeclared = undeclared_member(input_val)
        if undeclared is not None:
            raise HorsiesDefect(
                'GraphBuilder', f'the input of a node cannot be encoded: {MemberNotInType(undeclared).message}'
            )
        fields = _extract_top_level_fields(input_val)
        bindings: list[BridgeDict] = []
        bound_field_names: set[str] = set()
        if fields is not None:
            static_dict: BridgeDict = {}
            for name, val in fields.items():
                if isinstance(val, NodeBindingPlaceholder):
                    if val.kind in ('VALUES_OF', 'OUTCOMES_OF') and not val.node_ids:
                        static_dict[name] = []
                    else:
                        bindings.append(self._compile_placeholder(name, val))
                        bound_field_names.add(name)
                else:
                    static_dict[name] = _native_or_defect(val, name)
            static_json: str | None = (
                None if (not static_dict and bindings) else _encoded_or_defect(static_dict, 'the input').decode('utf-8')
            )
        else:
            if isinstance(input_val, NodeBindingPlaceholder):
                if input_val.kind != 'NODE_VALUE':
                    raise GraphBuildMistake(
                        'GraphBuilder',
                        GraphBuildMistakeCode.NODE_VALUE_USED_OUTSIDE_INPUT,
                        'only a node value can be the whole input of a node',
                    )
                bindings.append(self._compile_placeholder('', input_val))
                bound_field_names.add('')
                static_json = None
            else:
                static_json = _encoded_or_defect(input_val, 'the input').decode('utf-8')

        whole_value_input = is_whole_value_input(static_json, bindings)
        key_json: str | None = None
        if keyed is not None and key_field not in bound_field_names and not whole_value_input:
            encoded_key = limit_key_json(keyed, input_val, 'GraphBuilder')
            if isinstance(encoded_key, Err):
                raise HorsiesDefect(
                    'GraphBuilder', f'the run limit key of a node cannot be encoded: {encoded_key.error.message}'
                )
            key_json = encoded_key.value.decode('utf-8')
        return static_json, bindings, key_field, key_json

    def _compile_placeholder(self, field: str, ph: NodeBindingPlaceholder) -> BridgeDict:
        if ph.builder_id != self.builder_id:
            raise GraphBuildMistake(
                'GraphBuilder',
                GraphBuildMistakeCode.NODE_OF_ANOTHER_BUILDER,
                f'binding for field {field!r} references another GraphBuilder',
            )
        match ph.kind:
            case 'NODE_VALUE':
                seq = self.step_by_node_id[ph.node_id or '']
                return {'NODE_VALUE': {'field': field, 'source_step_seq': seq}}
            case 'NODE_OUTCOME':
                seq = self.step_by_node_id[ph.node_id or '']
                return {'NODE_OUTCOME': {'field': field, 'source_step_seq': seq}}
            case 'VALUES_OF':
                seqs = [self.step_by_node_id[nid] for nid in ph.node_ids]
                return {'VALUES_OF': {'field': field, 'source_step_seqs': seqs}}
            case 'OUTCOMES_OF':
                seqs = [self.step_by_node_id[nid] for nid in ph.node_ids]
                return {'OUTCOMES_OF': {'field': field, 'source_step_seqs': seqs}}
            case _:
                raise HorsiesDefect('GraphBuilder', f'unknown placeholder kind {ph.kind!r}')

    def add_task(
        self,
        node_id: str,
        task: Task[Any, Any, Any],
        # SAFETY: the input of a node is a user value of any type; `_compile_input_and_bindings` reads fields only from a mapping, a dataclass or a pydantic instance, and `encode_value` refuses a value that cannot cross the wire.
        input_val: object,
        *,
        waits_for: Join | None,
        deadline: Deadline | None = None,
        queue: Queue | None = None,
        priority: int | None = None,
        publish_as: AnyPublishedValue | None,
        end_hooks: Sequence[EndHook],
        among: Sequence[Task[Any, Any, Any]] | None,
    ) -> int:
        join_tree = self._compile_waits_for(waits_for)
        static_json, bindings, key_field, key_json = self._compile_input_and_bindings(
            input_val, task._run_limit
        )
        seq = self._next_step_seq()
        self.node_sites[seq] = caller_site()
        if node_id not in self.step_by_node_id:
            self.step_by_node_id[node_id] = seq
        self.nodes.append(
            {
                'step_seq': seq,
                'node_id': node_id,
                'waits_for': join_tree,
                'body': {
                    'TASK': {
                        'task_name': task.name,
                        'queue_override': None if queue is None else queue.name,
                        'priority_override': _node_priority(node_id, priority),
                        'static_input_json': static_json,
                        'input_bindings': bindings,
                        'publish_as': publish_as.name if publish_as is not None else None,
                        'end_hooks': _encode_hooks(end_hooks),
                        'run_limit_key_field': key_field,
                        'limit_key_json': key_json,
                        'deadline': _encode_task_deadline(deadline),
                        'among': None if among is None else [definition.name for definition in among],
                    }
                },
            }
        )
        self.node_targets.append(
            NodeTarget(
                node_id=node_id,
                kind='TASK',
                target_name=task.name,
                target_version=None,
                has_waits=join_tree is not None,
                has_bindings=bool(bindings),
                static_json=static_json,
                input_value=input_val,
                input_type=task._input_type,
                end_hooks=tuple(end_hooks),
                site=self.node_sites[seq],
            )
        )
        return seq

    def add_child(
        self,
        node_id: str,
        workflow: WorkflowDefinition,
        # SAFETY: the input of a node is a user value of any type; `_compile_input_and_bindings` reads fields only from a mapping, a dataclass or a pydantic instance, and `encode_value` refuses a value that cannot cross the wire.
        input_val: object,
        *,
        waits_for: Join | None,
        deadline: timedelta | None = None,
        priority: int | None = None,
        end_hooks: Sequence[EndHook],
        among: Sequence[WorkflowDefinition] | None,
    ) -> int:
        join_tree = self._compile_waits_for(waits_for)
        static_json, bindings, key_field, key_json = self._compile_input_and_bindings(
            input_val, workflow._run_limit
        )
        seq = self._next_step_seq()
        self.node_sites[seq] = caller_site()
        if node_id not in self.step_by_node_id:
            self.step_by_node_id[node_id] = seq
        self.nodes.append(
            {
                'step_seq': seq,
                'node_id': node_id,
                'waits_for': join_tree,
                'body': {
                    'CHILD_WORKFLOW': {
                        'workflow_name': workflow.name,
                        'version': workflow.version,
                        'priority_override': _node_priority(node_id, priority),
                        'static_input_json': static_json,
                        'input_bindings': bindings,
                        'publish_as': None,
                        'end_hooks': _encode_hooks(end_hooks),
                        'when_parent_ends': 'CANCEL',
                        'run_limit_key_field': key_field,
                        'limit_key_json': key_json,
                        'deadline': _encode_child_deadline(deadline),
                        'among': None if among is None else [definition.name for definition in among],
                    }
                },
            }
        )
        self.node_targets.append(
            NodeTarget(
                node_id=node_id,
                kind='WORKFLOW',
                target_name=workflow.name,
                target_version=workflow.version,
                has_waits=join_tree is not None,
                has_bindings=bool(bindings),
                static_json=static_json,
                input_value=input_val,
                input_type=workflow._input_type,
                end_hooks=tuple(end_hooks),
                site=self.node_sites[seq],
            )
        )
        return seq

    def add_signal_wait(
        self,
        node_id: str,
        signal_cls: type[object],
        *,
        until: timedelta | datetime,
        match_key: str | None,
        waits_for: Join | None,
    ) -> int:
        sig_name = signal_name_of(signal_cls)
        if sig_name is None:
            raise HorsiesDefect('GraphBuilder', f'signal class {signal_cls.__name__} is not decorated with @horsies.signal')
        join_tree = self._compile_waits_for(waits_for)
        seq = self._next_step_seq()
        self.node_sites[seq] = caller_site()
        if node_id not in self.step_by_node_id:
            self.step_by_node_id[node_id] = seq
        self.nodes.append(
            {
                'step_seq': seq,
                'node_id': node_id,
                'waits_for': join_tree,
                'body': {
                    'SIGNAL_WAIT': {
                        'signal_name': sig_name,
                        'match_key': {'declared': signal_match_key_rule_of(signal_cls), 'key': match_key},
                        'until': _encode_timer(until),
                        'publish_as': None,
                    }
                },
            }
        )
        return seq

    def add_sleep(
        self,
        node_id: str,
        until: timedelta | datetime,
        *,
        waits_for: Join | None,
    ) -> int:
        join_tree = self._compile_waits_for(waits_for)
        seq = self._next_step_seq()
        self.node_sites[seq] = caller_site()
        if node_id not in self.step_by_node_id:
            self.step_by_node_id[node_id] = seq
        self.nodes.append(
            {
                'step_seq': seq,
                'node_id': node_id,
                'waits_for': join_tree,
                'body': {'SLEEP': {'target': _encode_timer(until)}},
            }
        )
        return seq

    def add_join(self, node_id: str, join: Join) -> int:
        join_tree = self._compile_join_tree(join)
        seq = self._next_step_seq()
        self.node_sites[seq] = caller_site()
        if node_id not in self.step_by_node_id:
            self.step_by_node_id[node_id] = seq
        self.nodes.append(
            {
                'step_seq': seq,
                'node_id': node_id,
                'waits_for': join_tree,
                'body': 'JOIN',
            }
        )
        return seq

    def set_end(
        self, *, output: WorkNode[Any, Any] | GraphChildNode[Any] | SignalWaitNode[Any], completes_when: Join
    ) -> None:
        out_seq = self._check_node_owner(output)
        self.final_end = {
            'output_step_seq': out_seq,
            'completes_when': self._compile_join_tree(completes_when),
        }

    def to_blueprint_json(self, end_obj: GraphEnd[Any]) -> str:
        _ = end_obj
        if self.final_end is None:
            raise HorsiesDefect('GraphBuilder', 'graph builder did not call g.end(...)')
        doc: BridgeDict = {
            'data_version': GRAPH_BLUEPRINT_DATA_VERSION,
            'nodes': self.nodes,
            'end': self.final_end,
        }
        return json.dumps(doc, separators=(',', ':'), ensure_ascii=False, allow_nan=False)
