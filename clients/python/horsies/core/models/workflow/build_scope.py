"""The build of a graph workflow builder that runs in this context.

``GraphWorkflowBuilder.build`` enters a scope for each call. A spec that is
constructed inside the scope records it as its origin, and
``app.graph_workflow`` takes the workflow name from it. Outside every scope
the origin is ``OutsideBuilder``: such a spec does not come from a registered
builder, and no start takes it.
"""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Final


class BuildCallToken:
    """One call of a builder. Two tokens are equal only when they are the
    same object."""

    __slots__ = ()


@dataclass(frozen=True, slots=True)
class InBuilder:
    """A builder call runs: its registered name and the token of the call."""

    builder_name: str
    call_token: BuildCallToken


@dataclass(frozen=True, slots=True)
class OutsideBuilder:
    """No builder call runs."""


type BuildScope = InBuilder | OutsideBuilder
"""The builder call that runs in this context, or none."""

OUTSIDE_BUILDER: Final = OutsideBuilder()

_build_scope: ContextVar[BuildScope] = ContextVar(
    'horsies_graph_workflow_build_scope',
    default=OUTSIDE_BUILDER,
)


def current_build_scope() -> BuildScope:
    """The builder call that runs in this context. Pure read."""
    return _build_scope.get()


@contextmanager
def entered_build(builder_name: str) -> Generator[InBuilder]:
    """Run the body inside a new call of the builder ``builder_name``.

    Yields the scope with a new call token. On exit, also on an exception,
    the scope of the caller is restored. Does no I/O.
    """
    scope = InBuilder(builder_name=builder_name, call_token=BuildCallToken())
    reset_token = _build_scope.set(scope)
    try:
        yield scope
    finally:
        _build_scope.reset(reset_token)
