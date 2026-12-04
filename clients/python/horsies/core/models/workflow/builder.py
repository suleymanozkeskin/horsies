"""Typed graph workflow builders: ``@app.graph_workflow_builder("name")``.

A builder is a function with keyword-only typed parameters that returns
``app.graph_workflow(...)``. The decorator registers it on the app under its
name and gives back a ``GraphWorkflowBuilder[P, T]``: ``P`` is the parameters
of the function, ``T`` the output type of its spec. Every graph spec comes
from a registered builder; the spec carries the builder name.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Generic, Literal, ParamSpec, cast

from horsies.core.errors import HorsiesErrorCode, GraphWorkflowValidationError

from .allow_failed import AllowFailed, AllowFailedDependencies
from .build_scope import InBuilder, entered_build
from .enums import OutT
from .nodes import GraphWorkflowNode, TaskNode
from .typing_utils import validate_builder_output_match

if TYPE_CHECKING:
    from .spec import GraphWorkflowSpec

P = ParamSpec('P')


def _positional_inputs_refusal(builder_name: str, place: str, count: int) -> GraphWorkflowValidationError:
    """The refusal of positional inputs to a builder. Pure."""
    return GraphWorkflowValidationError(
        message=f'positional arguments not allowed in {place}',
        code=HorsiesErrorCode.GRAPH_POSITIONAL_INPUT_NOT_SUPPORTED,
        notes=[
            f"graph workflow builder '{builder_name}' received {count} positional arg(s)",
            'builder inputs are keyword-only; pass all arguments by keyword',
        ],
        help_text=f'change {place}(val1) to {place}(param1=val1)',
    )


@dataclass(frozen=True, slots=True)
class GraphWorkflowCall(Generic[OutT]):
    """A typed call of a graph workflow builder: the builder and its inputs.

    Made by ``builder.call(**inputs)``. It builds and starts nothing.
    """

    builder: GraphWorkflowBuilder[..., OutT]
    inputs: Mapping[str, Any]
    """The keyword inputs, read-only."""


class GraphWorkflowBuilder(Generic[P, OutT]):
    """A registered graph workflow builder.

    Made by ``@app.graph_workflow_builder("name")``; not constructed by user
    code. The type checker checks the inputs of ``build``, ``node(...)(...)``,
    ``call`` and ``add_check_case`` against the parameters of the function.
    """

    __slots__ = ('_name', '_function', '_check_cases')

    def __init__(
        self,
        *,
        name: str,
        function: Callable[P, GraphWorkflowSpec[OutT]],
    ) -> None:
        self._name = name
        self._function = function
        self._check_cases: list[Mapping[str, Any]] = []

    @property
    def name(self) -> str:
        """The registered name. It names the graph and every run of it."""
        return self._name

    @property
    def function(self) -> Callable[P, GraphWorkflowSpec[OutT]]:
        """The decorated function."""
        return self._function

    @property
    def check_cases(self) -> tuple[Mapping[str, Any], ...]:
        """The inputs that ``check`` builds the graph with, in the order of
        ``add_check_case``."""
        return tuple(self._check_cases)

    def __repr__(self) -> str:
        return f'GraphWorkflowBuilder(name={self._name!r})'

    def build(self, *args: P.args, **kwargs: P.kwargs) -> GraphWorkflowSpec[OutT]:
        """Build the spec of the graph for ``kwargs``. Starts nothing.

        Runs the function inside a new build scope, so ``app.graph_workflow``
        inside it takes this builder's name. An exception of the function
        propagates.

        Raises:
            GraphWorkflowValidationError: positional inputs (HRS-026); the function
                returned a value that is not a ``GraphWorkflowSpec``, or a spec
                that this call did not build (HRS-029); the output type does
                not match the declared ``GraphWorkflowSpec[T]`` (HRS-025).
            MultipleValidationErrors: the spec is not valid (raised by
                ``app.graph_workflow`` inside the function).
        """
        if args:
            raise _positional_inputs_refusal(self._name, 'builder.build', len(args))
        with entered_build(self._name) as scope:
            returned = cast(object, self._function(*args, **kwargs))
        spec = self._fresh_spec(returned, scope)
        validate_builder_output_match(self, spec)
        return spec

    def _fresh_spec(self, returned: object, scope: InBuilder) -> GraphWorkflowSpec[OutT]:
        """``returned`` as the spec of the call ``scope``. Pure.

        Raises:
            GraphWorkflowValidationError: HRS-029, ``returned`` is not a
                ``GraphWorkflowSpec``, or it was not built in ``scope``
                (a cached or prebuilt spec).
        """
        from .spec import GraphWorkflowSpec, spec_build_scope

        if not isinstance(returned, GraphWorkflowSpec):
            raise GraphWorkflowValidationError(
                message=(
                    f"graph workflow builder '{self._name}' returned "
                    f'{type(returned).__name__}, not a GraphWorkflowSpec'
                ),
                code=HorsiesErrorCode.GRAPH_BUILDER_EXCEPTION,
                help_text='return app.graph_workflow(...) from the builder',
            )
        spec = cast('GraphWorkflowSpec[OutT]', returned)
        if spec_build_scope(spec) != scope:
            raise GraphWorkflowValidationError(
                message=(
                    f"graph workflow builder '{self._name}' returned a spec that "
                    'this call did not build'
                ),
                code=HorsiesErrorCode.GRAPH_BUILDER_EXCEPTION,
                notes=[
                    'a builder must return a fresh GraphWorkflowSpec per call; '
                    'a cached or prebuilt spec is not supported',
                ],
                help_text='call app.graph_workflow(...) inside the builder on each call',
            )
        return spec

    def node(
        self,
        *,
        node_id: str | None = None,
        waits_for: Sequence[TaskNode[Any, Any] | GraphWorkflowNode[Any]] | None = None,
        args_from: Mapping[str, TaskNode[Any, Any] | GraphWorkflowNode[Any]] | None = None,
        graph_context_from: Sequence[TaskNode[Any, Any] | GraphWorkflowNode[Any]] | None = None,
        allow_failed_dependencies: AllowFailedDependencies = AllowFailed.NONE,
        join: Literal['all', 'any', 'quorum'] = 'all',
        min_success: int | None = None,
    ) -> GraphWorkflowNodeFactory[P, OutT]:
        """The factory of a child node of this graph: call it with the inputs.

        ``builder.node(node_id="x")(**inputs)`` gives a
        ``GraphWorkflowNode[T]``. An input given as ``from_node(upstream)``
        becomes an ``args_from`` entry, and ``upstream`` joins ``waits_for``.
        Pure: it only stores the options.
        """
        return GraphWorkflowNodeFactory(
            self,
            node_id=node_id,
            waits_for=waits_for,
            args_from=args_from,
            graph_context_from=graph_context_from,
            allow_failed_dependencies=allow_failed_dependencies,
            join=join,
            min_success=min_success,
        )

    def call(self, *args: P.args, **kwargs: P.kwargs) -> GraphWorkflowCall[OutT]:
        """A typed call value of this builder with ``kwargs``. Builds and
        starts nothing.

        Raises:
            GraphWorkflowValidationError: positional inputs (HRS-026).
        """
        if args:
            raise _positional_inputs_refusal(self._name, 'builder.call', len(args))
        return GraphWorkflowCall(builder=self, inputs=MappingProxyType(dict(kwargs)))

    def add_check_case(self, *args: P.args, **kwargs: P.kwargs) -> None:
        """Add the inputs ``kwargs`` as a case that ``check`` builds the graph with.

        ``check`` builds each case and checks the spec. A builder with a
        parameter that has no default needs at least one case (HRS-027).
        Effect: appends the case to this builder; nothing else.

        Raises:
            GraphWorkflowValidationError: positional inputs (HRS-026).
        """
        if args:
            raise _positional_inputs_refusal(self._name, 'builder.add_check_case', len(args))
        self._check_cases.append(MappingProxyType(dict(kwargs)))


class GraphWorkflowNodeFactory(Generic[P, OutT]):
    """Returned by ``builder.node(...)``. Call it with the builder inputs to
    make a ``GraphWorkflowNode``; the type checker checks them."""

    __slots__ = (
        '_builder',
        '_node_id',
        '_waits_for',
        '_args_from',
        '_graph_context_from',
        '_allow_failed_dependencies',
        '_join',
        '_min_success',
    )

    _builder: GraphWorkflowBuilder[P, OutT]
    _node_id: str | None
    _waits_for: Sequence[TaskNode[Any, Any] | GraphWorkflowNode[Any]] | None
    _args_from: Mapping[str, TaskNode[Any, Any] | GraphWorkflowNode[Any]] | None
    _graph_context_from: Sequence[TaskNode[Any, Any] | GraphWorkflowNode[Any]] | None
    _allow_failed_dependencies: AllowFailedDependencies
    _join: Literal['all', 'any', 'quorum']
    _min_success: int | None

    def __init__(
        self,
        builder: GraphWorkflowBuilder[P, OutT],
        *,
        node_id: str | None,
        waits_for: Sequence[TaskNode[Any, Any] | GraphWorkflowNode[Any]] | None,
        args_from: Mapping[str, TaskNode[Any, Any] | GraphWorkflowNode[Any]] | None,
        graph_context_from: Sequence[TaskNode[Any, Any] | GraphWorkflowNode[Any]] | None,
        allow_failed_dependencies: AllowFailedDependencies,
        join: Literal['all', 'any', 'quorum'],
        min_success: int | None,
    ) -> None:
        self._builder = builder
        self._node_id = node_id
        self._waits_for = waits_for
        self._args_from = args_from
        self._graph_context_from = graph_context_from
        self._allow_failed_dependencies = allow_failed_dependencies
        self._join = join
        self._min_success = min_success

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> GraphWorkflowNode[OutT]:
        """The child node with the inputs ``kwargs``. Pure.

        Raises:
            GraphWorkflowValidationError: positional inputs (HRS-026); an input
                is given both as ``from_node(...)`` and in ``args_from``
                (HRS-021).
        """
        from horsies.core.task_decorator import split_node_inputs

        if args:
            raise _positional_inputs_refusal(self._builder.name, 'builder.node()', len(args))
        inputs = split_node_inputs(
            target_label=f"graph workflow builder '{self._builder.name}'",
            kwargs=kwargs,
            explicit_args_from=self._args_from,
            waits_for=self._waits_for,
        )
        return GraphWorkflowNode(
            builder=self._builder,
            kwargs=inputs.static_kwargs,
            waits_for=inputs.waits_for,
            args_from=inputs.args_from,
            graph_context_from=(
                list(self._graph_context_from) if self._graph_context_from else None
            ),
            join=self._join,
            min_success=self._min_success,
            allow_failed_dependencies=self._allow_failed_dependencies,
            node_id=self._node_id,
        )
