"""Unit tests for GraphWorkflowSpec input isolation (BUG 2 regression).

Verifies that GraphWorkflowSpec.__post_init__ copies the input node graph
so each spec has independent nodes. Covers identity checks,
cross-reference remapping, kwargs isolation, explicit node_id preservation,
and validator preservation for invalid refs.
"""

from __future__ import annotations
from datetime import timedelta

from typing import Any
from dataclasses import dataclass

import pytest

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.app import Horsies
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.outcome import Succeeded, TaskOutcome
from horsies.core.models.tasks import TaskError
from horsies.core.models.task_send_types import TaskSendError, TaskSendResult
from horsies.core.task_decorator import TaskHandle, TaskFunction, NodeFactory, TaskFunctionWithOptions
from .task_function_fakes import NoSendInFake
from horsies.core.types.result import Ok, Result
from horsies.core.errors import MultipleValidationErrors
from tests.graph_builders import build_graph
from horsies.core.models.workflow import (
    TaskNode,
    GraphWorkflowSpec,
    GraphContext,
    NoGraphOutput,
    GraphWorkflowValidationError,
    SuccessPolicy,
    SuccessCase,
)


@dataclass
class MockFn(NoSendInFake, TaskFunction[Any, Any]):
    """Minimal TaskFunction mock for unit tests."""

    task_name: str
    queue: str | None = None
    task_options_json: str | None = None
    task_ok_type: Any = Any

    def __call__(self, *args: Any, **kwargs: Any) -> Result[Any, TaskError]:
        return Ok(None)

    def send(self, *args: Any, **kwargs: Any) -> TaskSendResult[TaskHandle[Any]]:
        return Ok(TaskHandle('mock'))

    async def send_async(self, *args: Any, **kwargs: Any) -> TaskSendResult[TaskHandle[Any]]:
        return Ok(TaskHandle('mock'))

    def with_options(self, **kwargs: Any) -> TaskFunctionWithOptions[Any, Any]:
        return self

    def resend(self, error: TaskSendError) -> TaskSendResult[TaskHandle[Any]]:
        return Ok(TaskHandle('mock'))

    async def resend_async(self, error: TaskSendError) -> TaskSendResult[TaskHandle[Any]]:
        return Ok(TaskHandle('mock'))

    def node(self, **kwargs: Any) -> NodeFactory[Any, Any]:
        return NodeFactory(function=self, **kwargs)  # type: ignore[arg-type]


@dataclass
class MockFnWithCtx(NoSendInFake, TaskFunction[Any, Any]):
    """MockFn that accepts graph_context (passes HRS-010 validator)."""

    task_name: str
    queue: str | None = None
    task_options_json: str | None = None
    task_ok_type: Any = Any

    def __call__(
        self,
        *args: Any,
        graph_context: GraphContext | None = None,
        **kwargs: Any,
    ) -> Result[Any, TaskError]:
        return Ok(None)

    def send(self, *args: Any, **kwargs: Any) -> TaskSendResult[TaskHandle[Any]]:
        return Ok(TaskHandle('mock'))

    async def send_async(self, *args: Any, **kwargs: Any) -> TaskSendResult[TaskHandle[Any]]:
        return Ok(TaskHandle('mock'))

    def with_options(self, **kwargs: Any) -> TaskFunctionWithOptions[Any, Any]:
        return self

    def resend(self, error: TaskSendError) -> TaskSendResult[TaskHandle[Any]]:
        return Ok(TaskHandle('mock'))

    async def resend_async(self, error: TaskSendError) -> TaskSendResult[TaskHandle[Any]]:
        return Ok(TaskHandle('mock'))

    def node(self, **kwargs: Any) -> NodeFactory[Any, Any]:
        return NodeFactory(function=self, **kwargs)  # type: ignore[arg-type]


def _target(
    *,
    url: str = '',
    data: TaskOutcome[Any, TaskError] | None = None,
) -> Result[Any, TaskError]:
    return Ok(None)


fn_a = MockFn(task_name='task_a')
fn_a._original_function = _target  # type: ignore[attr-defined]
fn_b = MockFn(task_name='task_b')
fn_b._original_function = _target  # type: ignore[attr-defined]
fn_c = MockFn(task_name='task_c')
fn_c._original_function = _target  # type: ignore[attr-defined]
fn_ctx = MockFnWithCtx(task_name='task_ctx')


@pytest.mark.unit
class TestSpecIsolation:
    """GraphWorkflowSpec.__post_init__ copies the input node graph."""

    # ------------------------------------------------------------------
    # Identity: spec holds copies, not originals
    # ------------------------------------------------------------------

    def test_spec_tasks_are_independent_copies(self) -> None:
        """Spec's task list contains copies, not the original node objects."""
        a = TaskNode(function=fn_a)
        b = TaskNode(function=fn_b, waits_for=[a])

        spec = GraphWorkflowSpec(name='wf', nodes=[a, b])

        assert spec.nodes[0] is not a
        assert spec.nodes[1] is not b

    # ------------------------------------------------------------------
    # Cross-reference remapping
    # ------------------------------------------------------------------

    def test_waits_for_remapped_to_copies(self) -> None:
        """waits_for refs point at the spec's own copies, not the originals."""
        a = TaskNode(function=fn_a)
        b = TaskNode(function=fn_b, waits_for=[a])

        spec = GraphWorkflowSpec(name='wf', nodes=[a, b])

        assert spec.nodes[1].waits_for[0] is spec.nodes[0]
        assert spec.nodes[1].waits_for[0] is not a

    def test_args_from_remapped_to_copies(self) -> None:
        """args_from values point at the spec's own copies."""
        a = TaskNode(function=fn_a)
        b = TaskNode(function=fn_b, waits_for=[a], args_from={'data': a})

        spec = GraphWorkflowSpec(name='wf', nodes=[a, b])

        assert spec.nodes[1].args_from['data'] is spec.nodes[0]
        assert spec.nodes[1].args_from['data'] is not a

    def test_workflow_context_from_remapped_to_copies(self) -> None:
        """graph_context_from refs point at the spec's own copies."""
        a = TaskNode(function=fn_a)
        b = TaskNode(function=fn_ctx, waits_for=[a], graph_context_from=[a])

        spec = GraphWorkflowSpec(name='wf', nodes=[a, b])

        assert spec.nodes[1].graph_context_from is not None
        assert spec.nodes[1].graph_context_from[0] is spec.nodes[0]
        assert spec.nodes[1].graph_context_from[0] is not a

    def test_output_remapped_to_copy(self) -> None:
        """output ref points at the spec's own copy."""
        a = TaskNode(function=fn_a)

        spec = GraphWorkflowSpec(name='wf', nodes=[a], output=a)

        assert spec.output is spec.nodes[0]
        assert spec.output is not a

    def test_success_policy_remapped_to_copies(self) -> None:
        """SuccessPolicy required and optional refs point at spec's own copies."""
        a = TaskNode(function=fn_a)
        b = TaskNode(function=fn_b, waits_for=[a])

        policy = SuccessPolicy(
            cases=[SuccessCase(required=[a])],
            optional=[b],
        )
        spec = GraphWorkflowSpec(name='wf', nodes=[a, b], success_policy=policy)

        assert spec.success_policy is not None
        assert spec.success_policy.cases[0].required[0] is spec.nodes[0]
        assert spec.success_policy.cases[0].required[0] is not a
        assert spec.success_policy.optional is not None
        assert spec.success_policy.optional[0] is spec.nodes[1]
        assert spec.success_policy.optional[0] is not b

    # ------------------------------------------------------------------
    # kwargs isolation
    # ------------------------------------------------------------------

    def test_kwargs_isolated_from_original(self) -> None:
        """Mutating original kwargs after spec construction does not affect the spec."""
        original_kwargs = {'url': 'https://example.com'}
        a = TaskNode(function=fn_a, kwargs=original_kwargs)

        spec = GraphWorkflowSpec(name='wf', nodes=[a])

        assert spec.nodes[0].kwargs is not original_kwargs
        assert spec.nodes[0].kwargs == {'url': 'https://example.com'}

        # Mutate original — spec must be unaffected
        original_kwargs['url'] = 'https://mutated.com'
        assert spec.nodes[0].kwargs['url'] == 'https://example.com'

    # ------------------------------------------------------------------
    # Node reuse across specs
    # ------------------------------------------------------------------

    def test_node_reuse_across_specs_independent_ids(self) -> None:
        """Reusing a node across two different-name specs produces correct node_ids.

        BUG 2 core fix: each spec has its own copy with the correct node_id,
        regardless of how many specs the same node is passed to.
        """
        node = TaskNode(function=fn_a)

        spec1 = GraphWorkflowSpec(name='alpha', nodes=[node])
        spec2 = GraphWorkflowSpec(name='beta', nodes=[node])

        # Each spec has independent, correct node_id
        assert spec1.nodes[0].node_id == 'alpha:0'
        assert spec2.nodes[0].node_id == 'beta:0'
        assert spec1.nodes[0] is not spec2.nodes[0]

    def test_explicit_node_id_preserved_on_reuse(self) -> None:
        """User-provided explicit node_id survives reuse across multiple specs."""
        node = TaskNode(function=fn_a, node_id='custom-stable-id')

        spec1 = GraphWorkflowSpec(name='alpha', nodes=[node])
        spec2 = GraphWorkflowSpec(name='beta', nodes=[node])

        assert spec1.nodes[0].node_id == 'custom-stable-id'
        assert spec2.nodes[0].node_id == 'custom-stable-id'
        assert spec1.nodes[0] is not spec2.nodes[0]

    def test_manual_node_id_override_after_auto_derive(self) -> None:
        """Manual node_id set after auto-derive is preserved by the next spec.

        Regression: _node_id_auto_derived was sticky — once True from spec1's
        auto-derive, a manual override between specs was still treated as
        stale and reset.
        """
        node = TaskNode(function=fn_a)

        spec1 = GraphWorkflowSpec(name='alpha', nodes=[node])
        assert spec1.nodes[0].node_id == 'alpha:0'

        # User manually overrides node_id between spec constructions
        node.node_id = 'manual-after-first-spec'

        spec2 = GraphWorkflowSpec(name='beta', nodes=[node])
        assert spec2.nodes[0].node_id == 'manual-after-first-spec'

    # ------------------------------------------------------------------
    # Condition lambda runtime coupling
    # ------------------------------------------------------------------

    def test_condition_closure_reads_original_node_id(self) -> None:
        """Condition lambdas that capture originals can resolve via ctx.result_for().

        This tests the real runtime coupling: lambdas close over original node
        objects and call ctx.result_for(original_node), which reads node.node_id
        to look up the result. The spec must ensure original.node_id is available
        for this lookup to succeed.
        """
        a = TaskNode(function=fn_a)
        b = TaskNode(function=fn_ctx, waits_for=[a], graph_context_from=[a])

        spec = GraphWorkflowSpec(name='wf', nodes=[a, b])

        # Build a GraphContext the way the engine would: keyed by
        # the spec copy's node_id.
        expected_result = Succeeded(42)
        ctx = GraphContext(
            workflow_id='test-wf-id',
            node_index=1,
            task_name='task_ctx',
            results_by_node_id={spec.nodes[0].node_id: expected_result},
        )

        # The closure captures `a` (original), not spec.tasks[0] (copy).
        # This must resolve successfully — proves the runtime coupling works.
        resolved = ctx.result_for(a)
        assert resolved == Succeeded(42)

    # ------------------------------------------------------------------
    # Invalid refs preserved for validators
    # ------------------------------------------------------------------

    def test_invalid_output_ref_preserved_for_validator(self) -> None:
        """Output pointing outside tasks still raises validation error after copy."""
        a = TaskNode(function=fn_a)
        orphan = TaskNode(function=fn_b)

        with pytest.raises((GraphWorkflowValidationError, MultipleValidationErrors)):
            GraphWorkflowSpec(name='wf', nodes=[a], output=orphan)

    def test_invalid_success_policy_ref_preserved_for_validator(self) -> None:
        """SuccessPolicy with ref outside tasks still raises validation error after copy."""
        a = TaskNode(function=fn_a)
        orphan = TaskNode(function=fn_b)

        policy = SuccessPolicy(
            cases=[SuccessCase(required=[orphan])],
        )
        with pytest.raises((GraphWorkflowValidationError, MultipleValidationErrors)):
            GraphWorkflowSpec(name='wf', nodes=[a], success_policy=policy)

    # ------------------------------------------------------------------
    # Callables shared, not copied
    # ------------------------------------------------------------------

    def test_fn_callable_shared_not_copied(self) -> None:
        """fn callable is shared by reference (not deep-copied)."""
        a = TaskNode(function=fn_a)
        b = TaskNode(
            function=fn_ctx,
            waits_for=[a],
            graph_context_from=[a],
        )

        spec = GraphWorkflowSpec(name='wf', nodes=[a, b])

        assert spec.nodes[0].function is fn_a
        assert spec.nodes[1].function is fn_ctx

    # ------------------------------------------------------------------
    # Failed spec does not mutate originals
    # ------------------------------------------------------------------

    def test_failed_spec_does_not_mutate_originals(self) -> None:
        """A GraphWorkflowSpec that fails validation must not back-propagate to originals.

        Regression: back-propagation ran before validation, so even invalid
        specs mutated the caller's node objects with index/node_id values.
        """
        a = TaskNode(function=fn_a)
        orphan = TaskNode(function=fn_b)

        assert a.node_id is None
        assert a.index is None

        with pytest.raises((GraphWorkflowValidationError, MultipleValidationErrors)):
            GraphWorkflowSpec(name='wf', nodes=[a], output=orphan)

        # Originals must be untouched after a failed spec
        assert a.node_id is None
        assert a.index is None


# =============================================================================
# Copy-on-build: a builder must not mutate the nodes it captures
# =============================================================================


@pytest.mark.unit
class TestCopyOnBuild:
    """build() must copy captured nodes before app.graph_workflow() enriches them."""

    def test_captured_nodes_not_enriched_by_build(self) -> None:
        """Queue/priority enrichment in app.graph_workflow() must not reach captured nodes."""
        app = _real_app()
        fetch = TaskNode(function=fn_a)
        process = TaskNode(function=fn_b, waits_for=[fetch])

        @app.graph_workflow_builder('copy_on_build_test')
        def copy_on_build() -> GraphWorkflowSpec[NoGraphOutput]:
            return app.graph_workflow(nodes=[fetch, process])

        # Snapshot pre-build state
        assert fetch.queue is None
        assert fetch.priority is None
        assert process.queue is None
        assert process.priority is None

        _spec = copy_on_build.build()

        # Captured nodes must be untouched
        assert fetch.queue is None
        assert fetch.priority is None
        assert process.queue is None
        assert process.priority is None

    def test_build_twice_produces_independent_specs(self) -> None:
        """Two build() calls must not share node identity."""
        app = _real_app()
        step = TaskNode(function=fn_a)

        @app.graph_workflow_builder('double_build_test')
        def double_build() -> GraphWorkflowSpec[NoGraphOutput]:
            return app.graph_workflow(nodes=[step])

        spec_1 = double_build.build()
        spec_2 = double_build.build()

        # Spec nodes are independent copies
        assert spec_1.nodes[0] is not spec_2.nodes[0]
        # Neither is the captured original
        assert spec_1.nodes[0] is not step
        assert spec_2.nodes[0] is not step


_REAL_BROKER = PostgresConfig(
    database_url='postgresql://user:pass@localhost/db',
)


def _real_app() -> Horsies:
    return Horsies(config=AppConfig(database_outage_tolerance=OutageTolerance.none(), idempotency_key_horizon=timedelta(days=1), database=_REAL_BROKER))


@pytest.mark.unit
class TestAppGraphWorkflowDoesNotMutateCaller:
    """app.graph_workflow() must resolve queue/priority on its own copies, never on
    the caller's TaskNode — reusing a node across workflows/configs has to be
    order-independent."""

    def test_caller_node_queue_priority_unchanged(self) -> None:
        app = _real_app()
        node = TaskNode(function=fn_a)
        assert node.queue is None
        assert node.priority is None

        spec = build_graph(app, 'wf', nodes=[node])

        # Caller's node is untouched...
        assert node.queue is None
        assert node.priority is None
        # ...while the spec's own copy carries the resolved values.
        assert spec.nodes[0] is not node
        assert spec.nodes[0].queue == 'default'
        assert spec.nodes[0].priority is not None

    def test_node_id_still_back_propagates(self) -> None:
        """The intended node_id/index back-propagation to the original is
        preserved (task-body ctx.result_for(original_node) relies on it)."""
        app = _real_app()
        node = TaskNode(function=fn_a)

        build_graph(app, 'wf', nodes=[node])

        assert node.node_id is not None
        assert node.index is not None

    def test_reuse_across_workflows_is_order_independent(self) -> None:
        app = _real_app()
        node = TaskNode(function=fn_a)

        build_graph(app, 'wf1', nodes=[node])
        # Second use must see the pristine node, not stale resolved state.
        assert node.queue is None
        assert node.priority is None
        build_graph(app, 'wf2', nodes=[node])
        assert node.queue is None
        assert node.priority is None
