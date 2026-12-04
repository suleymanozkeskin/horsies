"""The graph workflow builders of an app, by registered name.

``@app.graph_workflow_builder("name")`` registers a builder on its app. The
child build of a ``GraphWorkflowNode`` and the type reads of a stored child
result find the builder by that name, on the app of the process. A builder
of another app is never found.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from horsies.core.app import Horsies
    from horsies.core.models.workflow.builder import GraphWorkflowBuilder


@dataclass(frozen=True, slots=True)
class BuilderFound:
    """The app registers a builder under the name."""

    builder: GraphWorkflowBuilder[..., Any]


@dataclass(frozen=True, slots=True)
class BuilderNotRegistered:
    """The app registers no builder under ``name``."""

    name: str


type BuilderLookup = BuilderFound | BuilderNotRegistered


def find_builder(app: Horsies, name: str) -> BuilderLookup:
    """The builder that ``app`` registers under ``name``. Pure read of the
    app's registry; no I/O.

    Outcomes:
        BuilderFound: a builder with this name is registered on ``app``.
        BuilderNotRegistered: no builder with this name is registered on
            ``app`` (also an empty name).
    """
    builder = app.graph_workflow_builders.get(name)
    match builder:
        case None:
            return BuilderNotRegistered(name=name)
        case found:
            return BuilderFound(builder=found)
