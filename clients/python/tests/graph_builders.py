"""A graph from a registered builder, for tests that need one graph of fixed nodes.

Every graph spec comes from a registered builder. ``build_graph`` registers a
builder under ``name`` on ``app`` whose graph is the given nodes, and builds
it. Tests build the same name more than once on one app, so it first drops
the builder that an earlier call registered under that name.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, TypeVar, overload

from horsies.core.app import Horsies
from horsies.core.models.workflow import (
    GraphWorkflowNode,
    GraphWorkflowSpec,
    NoGraphOutput,
    OnError,
    SuccessPolicy,
    TaskNode,
)

OutT = TypeVar('OutT')

type AnyGraphNode = TaskNode[Any, Any] | GraphWorkflowNode[Any]


@overload
def build_graph(
    app: Horsies,
    name: str,
    *,
    nodes: Sequence[AnyGraphNode],
    output: TaskNode[OutT, Any] | GraphWorkflowNode[OutT],
    on_error: OnError = OnError.FAIL,
    success_policy: SuccessPolicy | None = None,
) -> GraphWorkflowSpec[OutT]: ...


@overload
def build_graph(
    app: Horsies,
    name: str,
    *,
    nodes: Sequence[AnyGraphNode],
    output: None = None,
    on_error: OnError = OnError.FAIL,
    success_policy: SuccessPolicy | None = None,
) -> GraphWorkflowSpec[NoGraphOutput]: ...


def build_graph(
    app: Horsies,
    name: str,
    *,
    nodes: Sequence[AnyGraphNode],
    output: TaskNode[OutT, Any] | GraphWorkflowNode[OutT] | None = None,
    on_error: OnError = OnError.FAIL,
    success_policy: SuccessPolicy | None = None,
) -> GraphWorkflowSpec[OutT] | GraphWorkflowSpec[NoGraphOutput]:
    """Register the builder ``name`` on ``app`` with these nodes and build it.

    Raises what ``builder.build()`` raises: the spec checks of
    ``app.graph_workflow`` and the builder checks.
    """
    app._graph_workflow_builders.pop(name, None)  # pyright: ignore[reportPrivateUsage]
    node_list = list(nodes)
    match output:
        case None:

            @app.graph_workflow_builder(name)
            def graph_without_output() -> GraphWorkflowSpec[NoGraphOutput]:
                return app.graph_workflow(
                    nodes=node_list,
                    on_error=on_error,
                    success_policy=success_policy,
                )

            return graph_without_output.build()
        case output_node:

            @app.graph_workflow_builder(name)
            def graph_with_output() -> GraphWorkflowSpec[Any]:
                return app.graph_workflow(
                    nodes=node_list,
                    output=output_node,
                    on_error=on_error,
                    success_policy=success_policy,
                )

            return graph_with_output.build()
