"""The one entry of the host checks: `run_client_checks`."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import dataclasses
from typing import TYPE_CHECKING, Any, cast

from horsies.core.client_checks.body_read import body_unreadable_problems
from horsies.core.client_checks.client_only import python_language_problems
from horsies.core.client_checks.definition_read import read_definition_problems
from horsies.core.client_checks.durable_scan import DurableBodyScan, scan_durable_body
from horsies.core.client_checks.graph_check import GraphBlueprint, check_graph_workflow
from horsies.core.client_checks.record_unions import RecordUnionWire, read_record_unions
from horsies.core.client_checks.subject import HostProblem, workflow_subject

if TYPE_CHECKING:
    from horsies._definitions import Definitions


@dataclasses.dataclass(frozen=True)
class ClientCheckFindings:
    """What the host checks found, as the bridge takes it: the graphs that the builders made, the scans of the durable
    bodies, and the host problems (the core gives each its severity)."""

    blueprints: list[GraphBlueprint]
    body_scans: list[DurableBodyScan]
    record_unions: list[RecordUnionWire]
    host_problems: list[HostProblem]


def run_client_checks(definitions: Definitions) -> ClientCheckFindings:
    """Runs every host check on `definitions`: the read of the definitions, the three Python body checks, the scan of
    each durable body, the run of each graph builder on its check inputs, and the body that no scan can read. Pure: it
    runs the builders of the graphs and reads source files, and does no other I/O."""
    from horsies._definitions import DurableFunction, Graph

    problems = read_definition_problems(definitions)
    problems.extend(python_language_problems(definitions))
    blueprints: list[GraphBlueprint] = []
    body_scans: list[DurableBodyScan] = []
    graphs_by_key: dict[tuple[str, int], Graph[Any, Any]] = {}
    for workflow in definitions._workflows:
        if isinstance(workflow, Graph):
            graphs_by_key[(workflow.name, workflow.version)] = workflow
    for workflow in definitions._workflows:
        if isinstance(workflow, DurableFunction):
            # SAFETY: the isinstance above narrows to `DurableFunction` with unknown type arguments; `Any` names them, and this code reads no type argument.
            durable = cast('DurableFunction[Any, Any, Any]', workflow)
            scan, scan_problems = scan_durable_body(durable)
            body_scans.append(scan)
            problems.extend(scan_problems)
            problems.extend(body_unreadable_problems(durable._body, workflow_subject(durable.name, durable.version)))
        elif isinstance(workflow, Graph):
            # SAFETY: the isinstance above narrows to `Graph` with unknown type arguments; `Any` names them, and this code reads no type argument.
            graph = cast('Graph[Any, Any]', workflow)
            graph_blueprints, graph_problems = check_graph_workflow(graph, graphs_by_key)
            blueprints.extend(graph_blueprints)
            problems.extend(graph_problems)
            problems.extend(body_unreadable_problems(graph._builder, workflow_subject(graph.name, graph.version)))
    return ClientCheckFindings(
        blueprints=blueprints,
        body_scans=body_scans,
        record_unions=read_record_unions(definitions),
        host_problems=problems,
    )
