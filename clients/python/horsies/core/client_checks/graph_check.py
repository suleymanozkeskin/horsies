"""Host checks of a graph: the clock in the builder, the run of the builder on each check input, and the nesting walk."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import ast
import dataclasses
import typing
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, TypedDict, cast, get_args, get_origin

import horsies._core as _core
from horsies._catalog.catalog import CheckProblemCode
from horsies._reasons import HorsiesDefect
from horsies._sites import SourceSite, raise_site, source_site_of
from horsies.core.client_checks.body_read import body_place, parse_function_tree
from horsies.core.client_checks.bounds import is_unencodable_text
from horsies.core.client_checks.child_nesting import NestedGraphRun, NestingCannotEnd, NestingEnds, walk_child_nesting
from horsies.core.client_checks.definition_read import end_hook_input_problems
from horsies.core.client_checks.listed_paths import listed_paths
from horsies.core.client_checks.names import dotted_name, names_bound_in, names_of_path
from horsies.core.client_checks.subject import HostProblem, HostSubject, host_problem, workflow_subject
from horsies._outcomes import Err, Ok
from horsies.core.bridge_dict import BridgeDict
from horsies.core.codec import _safe_type_hints, decode_bytes, decode_parsed, encode_value, parse_json_bytes, unwrap_type
from horsies.core.codec_failures import EncodeFailure, MemberNotInType, entry_place
from horsies.core.exception_text import exception_end_text
from horsies.core.graph import GraphBuildState, NodeTarget
from horsies.core.graph_mistake import GraphBuildMistake, GraphBuildMistakeCode

if TYPE_CHECKING:
    from horsies._definitions import Graph


class GraphBlueprint(TypedDict):
    """The blueprint that a graph builder made on one check input, as the bridge takes it."""

    workflow_name: str
    version: int
    check_input: bytes
    blueprint_json: str
    node_sites: dict[int, BridgeDict | None]


def _clock_reads_in_builder(wf: Graph[Any, Any], subject: HostSubject) -> list[HostProblem]:
    """`GRAPH_BUILDER_READS_CLOCK`: a call of a clock function in the builder (found by identity of its head name)."""
    tree = parse_function_tree(wf._builder)
    if tree is None:
        return []
    place = body_place(wf._builder)
    local_names = names_bound_in(tree)
    clock = listed_paths(CheckProblemCode.GRAPH_BUILDER_READS_CLOCK)
    found: list[HostProblem] = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        dotted = dotted_name(node.func)
        if dotted is None:
            continue
        text = clock.first_of(names_of_path(dotted, wf._builder, local_names))
        if text is not None:
            site = None if place is None else place.site_of(node)
            found.append(host_problem(CheckProblemCode.GRAPH_BUILDER_READS_CLOCK, subject, f'graph builder reads clock via {text}', site))
    return found


def check_graph_workflow(
    wf: Graph[Any, Any],
    graphs_by_key: Mapping[tuple[str, int], Graph[Any, Any]],
) -> tuple[list[GraphBlueprint], list[HostProblem]]:
    """Run static AST scan, `check_inputs` execution, and nesting walk for one `Graph`."""
    from horsies._context import GraphBuilder, StepEndHookInput

    subject = workflow_subject(wf.name, wf.version)
    site = source_site_of(wf)
    problems: list[HostProblem] = []
    blueprints: list[GraphBlueprint] = []

    problems.extend(_clock_reads_in_builder(wf, subject))

    for idx, check_in in enumerate(wf._check_inputs):
        state = GraphBuildState()
        builder = GraphBuilder(state)
        input_subject = HostSubject('CHECK_INPUT', name=wf.name, version=wf.version, index=idx)
        encoded_in = _check_input_bytes(check_in)
        if isinstance(encoded_in, Err):
            problems.append(
                host_problem(
                    CheckProblemCode.GRAPH_CHECK_INPUT_DOES_NOT_ENCODE,
                    input_subject,
                    f'{type(encoded_in.error).__name__}: {encoded_in.error.message}',
                    site,
                )
            )
            continue
        in_bytes = encoded_in.value
        try:
            end_obj = wf._builder(builder, check_in)
            bp_json = state.to_blueprint_json(end_obj)
            if is_unencodable_text(bp_json):
                problems.append(
                    host_problem(
                        CheckProblemCode.TEXT_NOT_UTF8,
                        input_subject,
                        'a blueprint node id has a lone surrogate that UTF-8 cannot encode',
                        site,
                    )
                )
                continue
            # Refuses a field that the form cannot hold. The check of the core refuses a text above its bound.
            _core.parse_graph_blueprint_data(bp_json)
        except GraphBuildMistake as mistake:
            match mistake.code:
                case GraphBuildMistakeCode.VALUE_OUT_OF_BOUND:
                    # A code of the core, so no host problem carries it: `definition_bounds` answers it.
                    pass
                case GraphBuildMistakeCode.NODE_OF_ANOTHER_BUILDER | GraphBuildMistakeCode.NODE_VALUE_USED_OUTSIDE_INPUT:
                    problems.append(
                        host_problem(CheckProblemCode(mistake.code.value), input_subject, mistake.detail, raise_site(mistake) or site)
                    )
            continue
        except HorsiesDefect as defect:
            problems.append(
                host_problem(CheckProblemCode.GRAPH_BUILDER_RAISED_ON_CHECK_INPUT, input_subject, defect.cause, raise_site(defect) or site)
            )
            continue
        except Exception as exc:
            problems.append(
                host_problem(
                    CheckProblemCode.GRAPH_BUILDER_RAISED_ON_CHECK_INPUT,
                    input_subject,
                    exception_end_text(exc),
                    raise_site(exc) or site,
                )
            )
            continue
        problems.extend(_node_static_input_problems(subject, state.node_targets))
        for target in state.node_targets:
            hook_problems = end_hook_input_problems(
                subject, target.end_hooks, StepEndHookInput, target.site or site, f'node {target.node_id!r}: '
            )
            for problem in hook_problems:
                if problem not in problems:  # two check inputs build the same node
                    problems.append(problem)
        from horsies._sites import site_dict

        blueprints.append(
            {
                'workflow_name': wf.name,
                'version': wf.version,
                'check_input': _PLAIN_STORED_HEADER + in_bytes,
                'blueprint_json': bp_json,
                'node_sites': {seq: site_dict(site) for seq, site in state.node_sites.items()},
            }
        )
        checked_run = NestedGraphRun(wf.name, wf.version, in_bytes, check_in)
        problems.extend(_nesting_problems(checked_run, state.node_targets, graphs_by_key, input_subject, site))

    return blueprints, problems


# The core compares `check_input` with the static input of a child start, which is held in the stored form: one
# header byte (`0x00`, plain JSON) before the JSON text.
_PLAIN_STORED_HEADER: Final[bytes] = b'\x00'

# The bytes of a check input of a graph that end hooks start. horsies writes the input of an end hook itself, so a sample
# of one has no JSON text. These bytes are no JSON, so the static input of a child start never equals them.
_END_HOOK_CHECK_INPUT: Final[bytes] = b'the input of an end hook'


# SAFETY: `check_input` is a value of any input type: the function reads only its class, and the encoder refuses a value it cannot write.
def _check_input_bytes(check_input: object) -> Ok[bytes] | Err[EncodeFailure]:
    """The JSON bytes of a check input, or `_END_HOOK_CHECK_INPUT` for the input of an end hook. `Err`: the value has no
    JSON form."""
    from horsies._context import RunEndHookInput, StepEndHookInput

    if isinstance(check_input, (RunEndHookInput, StepEndHookInput)):
        return Ok(_END_HOOK_CHECK_INPUT)
    return encode_value(check_input)


def _node_static_input_problems(subject: HostSubject, node_targets: Sequence[NodeTarget]) -> list[HostProblem]:
    """`NODE_INPUT_TYPE_MISMATCH`: a static node input does not decode as the input type of its task or workflow."""
    found: list[HostProblem] = []
    for target in node_targets:
        mismatch = _static_input_mismatch(target)
        if mismatch is None:
            continue
        found.append(
            host_problem(
                CheckProblemCode.NODE_INPUT_TYPE_MISMATCH,
                subject,
                f'node {target.node_id!r} input for {target.kind.lower()} {target.target_name!r}: {mismatch}',
                target.site,
            )
        )
    return found


def first_misfit_of_a_node_input(node_targets: Sequence[NodeTarget]) -> str | None:
    """The first static node input that does not decode as the input type of its task or workflow, as a text that names the
    node and the target. `None`: each input fits."""
    for target in node_targets:
        mismatch = _static_input_mismatch(target)
        if mismatch is not None:
            return f'the input of the node {target.node_id!r} does not fit the {target.kind.lower()} {target.target_name!r}: {mismatch}'
    return None


# SAFETY: `target.static_json` is the JSON text that the builder encoded for the node; `decode_bytes` and `decode_parsed` check the value against the target's declared input type.
def _static_input_mismatch(target: NodeTarget) -> str | None:
    if target.static_json is None:
        return None
    raw = target.static_json.encode('utf-8')
    if not target.has_bindings:
        decoded = decode_bytes(raw, target.input_type)
        return None if isinstance(decoded, Ok) else decoded.error.message
    return _partial_static_mismatch(raw, target.input_type)


# SAFETY: `raw` is JSON text that the builder encoded for the static members of a node; its parsed value is checked against the declared input type.
def _partial_static_mismatch(raw: bytes, declared: object) -> str | None:
    parsed = parse_json_bytes(raw)
    if isinstance(parsed, Err):
        return parsed.error.message
    value = parsed.value
    if not isinstance(value, dict):
        decoded = decode_parsed(value, declared)
        return None if isinstance(decoded, Ok) else decoded.error.message
    tp = unwrap_type(declared)
    origin = get_origin(tp)
    args = get_args(tp)
    # SAFETY: the `isinstance(value, dict)` check above proves that the JSON object keys are text.
    static = cast('dict[str, object]', value)
    if origin in (dict, Mapping, typing.Mapping):
        value_type = args[1] if len(args) > 1 else object
        for value in static.values():
            decoded = decode_parsed(value, value_type)
            if isinstance(decoded, Err):
                return decoded.error.message
        return None
    member_types = _record_member_types(tp, origin)
    if member_types is None:
        return None
    for position, (key, value) in enumerate(static.items()):
        if key not in member_types:
            return MemberNotInType(entry_place(position)).message
        decoded = decode_parsed(value, member_types[key])
        if isinstance(decoded, Err):
            return decoded.error.message
    return None


# SAFETY: `tp` and `origin` are Python type expressions of the declared input of a node; the function reads only TypedDict and dataclass forms.
def _record_member_types(tp: object, origin: object) -> Mapping[str, object] | None:
    if typing.is_typeddict(tp):
        # SAFETY: `typing.is_typeddict` above proves that `tp` is a TypedDict class.
        return _safe_type_hints(cast('type[object]', tp))
    record = origin if isinstance(origin, type) else tp
    if isinstance(record, type) and dataclasses.is_dataclass(record):
        return _safe_type_hints(record)
    return None


def _nesting_problems(
    checked_run: NestedGraphRun,
    node_targets: Sequence[NodeTarget],
    graphs_by_key: Mapping[tuple[str, int], Graph[Any, Any]],
    subject: HostSubject,
    site: SourceSite | None,
) -> list[HostProblem]:
    """`CHILD_NESTING_CANNOT_END` for the run of a check input, whose builder made `node_targets`. Effects: runs the
    builders of the child graphs."""

    def child_starts_of(run: NestedGraphRun) -> list[NestedGraphRun]:
        return _child_runs(node_targets) if run is checked_run else _child_runs_of(run, graphs_by_key)

    match walk_child_nesting(checked_run, child_starts_of):
        case NestingEnds():
            return []
        case NestingCannotEnd(at=at):
            detail = f'unbounded child graph nesting at {at.workflow_name} version {at.version}'
            return [host_problem(CheckProblemCode.CHILD_NESTING_CANNOT_END, subject, detail, site)]


def _child_runs(node_targets: Sequence[NodeTarget]) -> list[NestedGraphRun]:
    """The child workflows that a builder starts at once: its child nodes with no `waits_for`, no bound input, and an
    input that has a JSON form."""
    runs: list[NestedGraphRun] = []
    for target in node_targets:
        if target.kind != 'WORKFLOW' or target.has_waits or target.has_bindings or target.target_version is None:
            continue
        encoded = encode_value(target.input_value)
        if isinstance(encoded, Ok):
            runs.append(NestedGraphRun(target.target_name, target.target_version, encoded.value, target.input_value))
    return runs


def _child_runs_of(run: NestedGraphRun, graphs_by_key: Mapping[tuple[str, int], Graph[Any, Any]]) -> list[NestedGraphRun]:
    """The child workflows that the builder of `run` starts at once. Empty when the run is no graph of the definitions, and
    when its builder raises on this input. Effects: runs the builder."""
    from horsies._context import GraphBuilder

    graph = graphs_by_key.get((run.workflow_name, run.version))
    if graph is None:
        return []
    state = GraphBuildState()
    try:
        graph._builder(GraphBuilder(state), run.input_value)
    # kein-slop: ignore[no-swallowed-failure] -- a child builder that raises on this input yields no node targets to follow; the check of the child graph itself reports that build
    except Exception:
        return []
    return _child_runs(state.node_targets)
