"""Host checks of a graph: the clock in the builder, the run of the builder on each check input, and the nesting walk."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import ast
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, TypedDict

import horsies._core as _core
from horsies._catalog.catalog import CheckProblemCode
from horsies._catalog.defaults import CHILD_NESTING_WALK_DEPTH_MAXIMUM
from horsies._reasons import HorsiesDefect
from horsies.core.client_checks.body_read import parse_function_tree
from horsies.core.client_checks.bounds import is_unencodable_text
from horsies.core.client_checks.durable_scan import CLOCK_CALLS
from horsies.core.client_checks.names import canonical_path, dotted_name, matching_text, names_bound_in
from horsies.core.client_checks.subject import HostProblem, HostSubject, host_problem, workflow_subject
from horsies._outcomes import Err
from horsies.core.codec import encode_value
from horsies.core.graph import GraphBuildState
from horsies.core.graph_mistake import GraphBuildMistake

if TYPE_CHECKING:
    from horsies._definitions import Graph

_MAX_NESTING_WALK_DEPTH: Final[int] = CHILD_NESTING_WALK_DEPTH_MAXIMUM


class GraphBlueprint(TypedDict):
    """The blueprint that a graph builder made on one check input, as the bridge takes it."""

    workflow_name: str
    version: int
    check_input: bytes
    blueprint_json: str


def _clock_reads_in_builder(wf: Graph[Any, Any], subject: HostSubject) -> list[HostProblem]:
    """`GRAPH_BUILDER_READS_CLOCK`: a call of a clock function in the builder (found by identity of its head name)."""
    tree = parse_function_tree(wf._builder)
    if tree is None:
        return []
    local_names = names_bound_in(tree)
    found: list[HostProblem] = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        dotted = dotted_name(node.func)
        if dotted is None:
            continue
        text = matching_text(canonical_path(dotted, wf._builder, local_names))
        if text in CLOCK_CALLS:
            found.append(host_problem(CheckProblemCode.GRAPH_BUILDER_READS_CLOCK, subject, f'graph builder reads clock via {text}'))
    return found


def check_graph_workflow(
    wf: Graph[Any, Any],
    graphs_by_key: Mapping[tuple[str, int], Graph[Any, Any]],
) -> tuple[list[GraphBlueprint], list[HostProblem]]:
    """Run static AST scan, `check_inputs` execution, and nesting walk for one `Graph`."""
    from horsies._context import GraphBuilder

    subject = workflow_subject(wf.name, wf.version)
    problems: list[HostProblem] = []
    blueprints: list[GraphBlueprint] = []

    problems.extend(_clock_reads_in_builder(wf, subject))

    for idx, check_in in enumerate(wf._check_inputs):
        state = GraphBuildState()
        builder = GraphBuilder(state)
        input_subject = HostSubject('CHECK_INPUT', name=wf.name, version=wf.version, index=idx)
        encoded_in = encode_value(check_in)
        if isinstance(encoded_in, Err):
            problems.append(
                host_problem(
                    CheckProblemCode.GRAPH_CHECK_INPUT_DOES_NOT_ENCODE,
                    input_subject,
                    f'{type(encoded_in.error).__name__}: {encoded_in.error.message}',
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
                    )
                )
                continue
            _core.parse_graph_blueprint_data(bp_json)
        except GraphBuildMistake as mistake:
            problems.append(host_problem(CheckProblemCode(mistake.code.value), input_subject, mistake.detail))
            continue
        except HorsiesDefect as defect:
            problems.append(host_problem(CheckProblemCode.GRAPH_BUILDER_RAISED_ON_CHECK_INPUT, input_subject, defect.cause))
            continue
        except Exception as exc:
            problems.append(
                host_problem(
                    CheckProblemCode.GRAPH_BUILDER_RAISED_ON_CHECK_INPUT,
                    input_subject,
                    f'{type(exc).__name__}: {exc}',
                )
            )
            continue
        blueprints.append(
            {
                'workflow_name': wf.name,
                'version': wf.version,
                'check_input': _PLAIN_STORED_HEADER + in_bytes,
                'blueprint_json': bp_json,
            }
        )
        _walk_child_nesting(
            wf_name=wf.name,
            version=wf.version,
            input_bytes=in_bytes,
            node_targets=state.node_targets,
            graphs_by_key=graphs_by_key,
            visited={(wf.name, wf.version, in_bytes)},
            depth=0,
            subject=subject,
            problems=problems,
        )

    return blueprints, problems


# The core compares `check_input` with the static input of a child start, which is held in the stored form: one
# header byte (`0x00`, plain JSON) before the JSON text.
_PLAIN_STORED_HEADER: Final[bytes] = b'\x00'


def _walk_child_nesting(
    *,
    wf_name: str,
    version: int,
    input_bytes: bytes,
    node_targets: Sequence[tuple[str, str, int | None, bool, bool, object]],
    graphs_by_key: Mapping[tuple[str, int], Graph[Any, Any]],
    visited: set[tuple[str, int, bytes]],
    depth: int,
    subject: HostSubject,
    problems: list[HostProblem],
) -> None:
    from horsies._context import GraphBuilder

    for kind, target_name, target_ver, has_waits, has_bindings, child_input in node_targets:
        if kind != 'WORKFLOW' or has_waits or has_bindings or target_ver is None:
            continue
        child_graph = graphs_by_key.get((target_name, target_ver))
        if child_graph is None:
            continue
        encoded_child = encode_value(child_input)
        if isinstance(encoded_child, Err):
            continue
        child_bytes = encoded_child.value
        if target_name == wf_name and target_ver == version and child_bytes == input_bytes:
            # The core answers GRAPH_NESTS_ITSELF_WITHOUT_WAITS_FOR for this node; the walk reports no second code.
            continue
        key = (target_name, target_ver, child_bytes)
        if key in visited or depth + 1 > _MAX_NESTING_WALK_DEPTH:
            problems.append(
                host_problem(
                    CheckProblemCode.CHILD_NESTING_CANNOT_END,
                    subject,
                    f'unbounded child graph nesting at {target_name} v{target_ver}',
                )
            )
            return
        child_state = GraphBuildState()
        try:
            child_graph._builder(GraphBuilder(child_state), child_input)
        # kein-slop: ignore[no-swallowed-failure] -- a child builder that raises on this input yields no node targets to follow; the check of the child graph itself reports that build
        except Exception:
            continue
        _walk_child_nesting(
            wf_name=target_name,
            version=target_ver,
            input_bytes=child_bytes,
            node_targets=child_state.node_targets,
            graphs_by_key=graphs_by_key,
            visited=visited | {key},
            depth=depth + 1,
            subject=subject,
            problems=problems,
        )
