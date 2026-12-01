"""Unit tests for workflow models (no database required)."""

from __future__ import annotations

from typing import Any
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import pytest

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies import JsonValue
from horsies.core.models.outcome import Succeeded, TaskOutcome
from horsies.core.models.tasks import TaskError
from horsies.core.models.task_send_types import TaskSendError, TaskSendResult
from horsies.core.task_decorator import TaskHandle, TaskFunction, NodeFactory, TaskFunctionWithOptions, from_node
from .task_function_fakes import NoSendInFake
from horsies.core.types.result import Ok, Result
from horsies.core.models.workflow import (
    NODE_ID_PATTERN,
    NoWorkflowOutput,
    NodeKey,
    TaskNode,
    SubWorkflowNode,
    SubWorkflowSummary,
    WorkflowSpec,
    WorkflowContext,
    WorkflowMetadata,
    WorkflowStatus,
    WorkflowNodeStatus,
    OnError,
    WorkflowValidationError,
    SuccessPolicy,
    SuccessCase,
    WorkflowDefinition,
    WorkflowDefinitionConfig,
    node_id_from_text,
    NodeNotInContext,
    WorkflowContextMissingId,
)
from horsies._catalog.task_codes import ContractCode
from horsies.core.errors import HorsiesErrorCode, HorsiesError, MultipleValidationErrors


_definition_key_counter = 0


def _definition_key(label: str) -> str:
    global _definition_key_counter
    _definition_key_counter += 1
    return f'tests.unit.test_workflow_models.{label}.v{_definition_key_counter}'


# =============================================================================
# Mock TaskWrapper for unit tests
# =============================================================================


def _open_target(
    *,
    payload: JsonValue = None,
    url: str = '',
    data: TaskOutcome[Any, TaskError] | None = None,
    input: TaskOutcome[Any, TaskError] | None = None,
) -> Result[Any, TaskError]:
    """The typed callable behind `MockTaskWrapper`: a node binds to its names."""
    return Ok(None)


def _ctx_target(
    *,
    input: TaskOutcome[Any, TaskError] | None = None,
    workflow_context: WorkflowContext | None = None,
) -> Result[Any, TaskError]:
    return Ok(None)


def _params_target(
    required: TaskOutcome[int, TaskError],
    *,
    flag: bool,
) -> Result[Any, TaskError]:
    return Ok(None)


@dataclass
class MockTaskWrapper(NoSendInFake, TaskFunction[Any, Any]):
    """Mock TaskWrapper for unit tests."""

    _original_function = staticmethod(_open_target)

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

    def node(
        self,
        *,
        waits_for: Any = None,
        workflow_context_from: Any = None,
        args_from: Any = None,
        queue: Any = None,
        priority: Any = None,
        allow_failed_dependencies: bool = False,
        join: Any = 'all',
        min_success: Any = None,
        good_until: Any = None,
        node_id: Any = None,
    ) -> NodeFactory[Any, Any]:
        return NodeFactory(
            function=self,  # type: ignore[arg-type]
            waits_for=waits_for,
            workflow_context_from=workflow_context_from,
            args_from=args_from,
            queue=queue,
            priority=priority,
            allow_failed_dependencies=allow_failed_dependencies,
            join=join,
            min_success=min_success,
            good_until=good_until,
            node_id=node_id,
        )


@dataclass
class MockTaskWrapperWithCtx(NoSendInFake, TaskFunction[Any, Any]):
    """Mock TaskWrapper that accepts workflow_context."""

    _original_function = staticmethod(_ctx_target)

    task_name: str
    queue: str | None = None
    task_options_json: str | None = None
    task_ok_type: Any = Any

    def __call__(
        self,
        workflow_context: WorkflowContext | None = None,
        *args: Any,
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

    def node(
        self,
        *,
        waits_for: Any = None,
        workflow_context_from: Any = None,
        args_from: Any = None,
        queue: Any = None,
        priority: Any = None,
        allow_failed_dependencies: bool = False,
        join: Any = 'all',
        min_success: Any = None,
        good_until: Any = None,
        node_id: Any = None,
    ) -> NodeFactory[Any, Any]:
        return NodeFactory(
            function=self,  # type: ignore[arg-type]
            waits_for=waits_for,
            workflow_context_from=workflow_context_from,
            args_from=args_from,
            queue=queue,
            priority=priority,
            allow_failed_dependencies=allow_failed_dependencies,
            join=join,
            min_success=min_success,
            good_until=good_until,
            node_id=node_id,
        )


@dataclass
class MockTaskWrapperWithParams(NoSendInFake, TaskFunction[Any, Any]):
    """Mock TaskWrapper with required parameters for signature validation."""

    _original_function = staticmethod(_params_target)

    task_name: str
    queue: str | None = None
    task_options_json: str | None = None
    task_ok_type: Any = Any

    def __call__(
        self,
        required: TaskOutcome[int, TaskError],
        *,
        flag: bool,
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

    def node(
        self,
        *,
        waits_for: Any = None,
        workflow_context_from: Any = None,
        args_from: Any = None,
        queue: Any = None,
        priority: Any = None,
        allow_failed_dependencies: bool = False,
        join: Any = 'all',
        min_success: Any = None,
        good_until: Any = None,
        node_id: Any = None,
    ) -> NodeFactory[Any, Any]:
        return NodeFactory(
            function=self,  # type: ignore[arg-type]
            waits_for=waits_for,
            workflow_context_from=workflow_context_from,
            args_from=args_from,
            queue=queue,
            priority=priority,
            allow_failed_dependencies=allow_failed_dependencies,
            join=join,
            min_success=min_success,
            good_until=good_until,
            node_id=node_id,
        )


@dataclass
class MockTaskWrapperWithOptionalParam(NoSendInFake, TaskFunction[Any, Any]):
    """Mock TaskWrapper whose args_from target has a default value."""

    task_name: str
    queue: str | None = None
    task_options_json: str | None = None
    task_ok_type: Any = Any

    def __call__(
        self,
        maybe_result: TaskOutcome[int, TaskError] | None = None,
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

    def node(
        self,
        *,
        waits_for: Any = None,
        workflow_context_from: Any = None,
        args_from: Any = None,
        queue: Any = None,
        priority: Any = None,
        allow_failed_dependencies: bool = False,
        join: Any = 'all',
        min_success: Any = None,
        good_until: Any = None,
        node_id: Any = None,
    ) -> NodeFactory[Any, Any]:
        return NodeFactory(
            function=self,  # type: ignore[arg-type]
            waits_for=waits_for,
            workflow_context_from=workflow_context_from,
            args_from=args_from,
            queue=queue,
            priority=priority,
            allow_failed_dependencies=allow_failed_dependencies,
            join=join,
            min_success=min_success,
            good_until=good_until,
            node_id=node_id,
        )


@dataclass
class MockTaskWrapperWithKwargs(NoSendInFake, TaskFunction[Any, Any]):
    """Mock TaskWrapper that accepts **kwargs (validation should allow any key)."""

    task_name: str
    queue: str | None = None
    task_options_json: str | None = None
    task_ok_type: Any = Any

    def __call__(self, **kwargs: Any) -> Result[Any, TaskError]:
        _ = kwargs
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

    def node(
        self,
        *,
        waits_for: Any = None,
        workflow_context_from: Any = None,
        args_from: Any = None,
        queue: Any = None,
        priority: Any = None,
        allow_failed_dependencies: bool = False,
        join: Any = 'all',
        min_success: Any = None,
        good_until: Any = None,
        node_id: Any = None,
    ) -> NodeFactory[Any, Any]:
        return NodeFactory(
            function=self,  # type: ignore[arg-type]
            waits_for=waits_for,
            workflow_context_from=workflow_context_from,
            args_from=args_from,
            queue=queue,
            priority=priority,
            allow_failed_dependencies=allow_failed_dependencies,
            join=join,
            min_success=min_success,
            good_until=good_until,
            node_id=node_id,
        )


@dataclass
class MockTaskWrapperWithRequiredMeta(NoSendInFake, TaskFunction[Any, Any]):
    """Mock TaskWrapper with required workflow_meta for signature validation."""

    task_name: str
    queue: str | None = None
    task_options_json: str | None = None
    task_ok_type: Any = Any

    def __call__(
        self,
        workflow_meta: WorkflowMetadata,
    ) -> Result[Any, TaskError]:
        _ = workflow_meta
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

    def node(
        self,
        *,
        waits_for: Any = None,
        workflow_context_from: Any = None,
        args_from: Any = None,
        queue: Any = None,
        priority: Any = None,
        allow_failed_dependencies: bool = False,
        join: Any = 'all',
        min_success: Any = None,
        good_until: Any = None,
        node_id: Any = None,
    ) -> NodeFactory[Any, Any]:
        return NodeFactory(
            function=self,  # type: ignore[arg-type]
            waits_for=waits_for,
            workflow_context_from=workflow_context_from,
            args_from=args_from,
            queue=queue,
            priority=priority,
            allow_failed_dependencies=allow_failed_dependencies,
            join=join,
            min_success=min_success,
            good_until=good_until,
            node_id=node_id,
        )


@dataclass
class MockTaskWrapperInt(NoSendInFake, TaskFunction[Any, int]):
    """Mock producer wrapper with concrete ok-type int."""

    task_name: str
    queue: str | None = None
    task_options_json: str | None = None
    task_ok_type: Any = int

    def __call__(self, *args: Any, **kwargs: Any) -> Result[int, TaskError]:
        _ = args
        _ = kwargs
        return Ok(1)

    def send(self, *args: Any, **kwargs: Any) -> TaskSendResult[TaskHandle[int]]:
        return Ok(TaskHandle('mock'))

    async def send_async(self, *args: Any, **kwargs: Any) -> TaskSendResult[TaskHandle[int]]:
        return Ok(TaskHandle('mock'))

    def with_options(self, **kwargs: Any) -> TaskFunctionWithOptions[Any, Any]:
        return self

    def resend(self, error: TaskSendError) -> TaskSendResult[TaskHandle[int]]:
        return Ok(TaskHandle('mock'))

    async def resend_async(self, error: TaskSendError) -> TaskSendResult[TaskHandle[int]]:
        return Ok(TaskHandle('mock'))

    def node(
        self,
        *,
        waits_for: Any = None,
        workflow_context_from: Any = None,
        args_from: Any = None,
        queue: Any = None,
        priority: Any = None,
        allow_failed_dependencies: bool = False,
        join: Any = 'all',
        min_success: Any = None,
        good_until: Any = None,
        node_id: Any = None,
    ) -> NodeFactory[Any, int]:
        return NodeFactory(
            function=self,  # type: ignore[arg-type]
            waits_for=waits_for,
            workflow_context_from=workflow_context_from,
            args_from=args_from,
            queue=queue,
            priority=priority,
            allow_failed_dependencies=allow_failed_dependencies,
            join=join,
            min_success=min_success,
            good_until=good_until,
            node_id=node_id,
        )


@dataclass
class MockTaskWrapperWithStringResultParam(NoSendInFake, TaskFunction[Any, Any]):
    """Mock consumer expecting TaskOutcome[str, TaskError] for args_from."""

    task_name: str
    queue: str | None = None
    task_options_json: str | None = None
    task_ok_type: Any = Any

    def __call__(
        self,
        required: TaskOutcome[str, TaskError],
        *,
        flag: bool,
    ) -> Result[Any, TaskError]:
        _ = required
        _ = flag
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

    def node(
        self,
        *,
        waits_for: Any = None,
        workflow_context_from: Any = None,
        args_from: Any = None,
        queue: Any = None,
        priority: Any = None,
        allow_failed_dependencies: bool = False,
        join: Any = 'all',
        min_success: Any = None,
        good_until: Any = None,
        node_id: Any = None,
    ) -> NodeFactory[Any, Any]:
        return NodeFactory(
            function=self,  # type: ignore[arg-type]
            waits_for=waits_for,
            workflow_context_from=workflow_context_from,
            args_from=args_from,
            queue=queue,
            priority=priority,
            allow_failed_dependencies=allow_failed_dependencies,
            join=join,
            min_success=min_success,
            good_until=good_until,
            node_id=node_id,
        )


@dataclass
class MockTaskWrapperWithRawParam(NoSendInFake, TaskFunction[Any, Any]):
    """Mock consumer with non-TaskOutcome annotation for args_from validation."""

    task_name: str
    queue: str | None = None
    task_options_json: str | None = None
    task_ok_type: Any = Any

    def __call__(
        self,
        required: int,
        *,
        flag: bool,
    ) -> Result[Any, TaskError]:
        _ = required
        _ = flag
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

    def node(
        self,
        *,
        waits_for: Any = None,
        workflow_context_from: Any = None,
        args_from: Any = None,
        queue: Any = None,
        priority: Any = None,
        allow_failed_dependencies: bool = False,
        join: Any = 'all',
        min_success: Any = None,
        good_until: Any = None,
        node_id: Any = None,
    ) -> NodeFactory[Any, Any]:
        return NodeFactory(
            function=self,  # type: ignore[arg-type]
            waits_for=waits_for,
            workflow_context_from=workflow_context_from,
            args_from=args_from,
            queue=queue,
            priority=priority,
            allow_failed_dependencies=allow_failed_dependencies,
            join=join,
            min_success=min_success,
            good_until=good_until,
            node_id=node_id,
        )


# =============================================================================
# TaskNode Tests
# =============================================================================


@pytest.mark.unit
class TestTaskNode:
    """Tests for TaskNode dataclass."""

    def test_tasknode_basic_construction(self) -> None:
        """TaskNode can be constructed with fn and kwargs."""
        mock_fn = MockTaskWrapper(task_name='test_task')
        node = TaskNode(
            function=mock_fn,
            kwargs={'key': 'value'},
        )

        assert node.function == mock_fn
        assert node.args == ()
        assert node.kwargs == {'key': 'value'}

    def test_tasknode_rejects_positional_args_param(self) -> None:
        """TaskNode constructor rejects args=... (kwargs-only contract)."""
        mock_fn = MockTaskWrapper(task_name='test_task')
        with pytest.raises(TypeError, match="unexpected keyword argument 'args'"):
            TaskNode(function=mock_fn, args=(1,))  # type: ignore[call-arg]

    def test_tasknode_task_name_property(self) -> None:
        """task_name property returns fn.task_name."""
        mock_fn = MockTaskWrapper(task_name='my_task_name')
        node = TaskNode(function=mock_fn)

        assert node.task_name == 'my_task_name'

    def test_tasknode_defaults(self) -> None:
        """Default values for optional fields."""
        mock_fn = MockTaskWrapper(task_name='test')
        node = TaskNode(function=mock_fn)

        assert node.args == ()
        assert node.kwargs == {}
        assert node.waits_for == []
        assert node.args_from == {}
        assert node.workflow_context_from is None
        assert node.queue is None
        assert node.priority is None
        assert node.index is None

    def test_tasknode_allow_failed_dependencies_default(self) -> None:
        """allow_failed_dependencies defaults to False."""
        mock_fn = MockTaskWrapper(task_name='test')
        node = TaskNode(function=mock_fn)

        assert node.allow_failed_dependencies is False

    def test_tasknode_allow_failed_dependencies_true(self) -> None:
        """allow_failed_dependencies can be set to True."""
        mock_fn = MockTaskWrapper(task_name='test')
        node = TaskNode(function=mock_fn, allow_failed_dependencies=True)

        assert node.allow_failed_dependencies is True


# =============================================================================
# WorkflowSpec Validation Tests
# =============================================================================


@pytest.mark.unit
class TestWorkflowSpecValidation:
    """Tests for WorkflowSpec DAG validation."""

    def test_empty_tasks_raises_no_nodes(self) -> None:
        """WorkflowSpec with tasks=[] raises WORKFLOW_NO_NODES."""
        with pytest.raises(WorkflowValidationError, match='has no nodes') as exc_info:
            WorkflowSpec(name='empty', nodes=[])
        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_NO_NODES

    def test_valid_linear_dag(self) -> None:
        """A -> B -> C passes validation."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')
        fn_c = MockTaskWrapperWithCtx(task_name='task_c')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(function=fn_b, waits_for=[node_a])
        node_c = TaskNode(function=fn_c, waits_for=[node_b])

        # Should not raise
        spec = WorkflowSpec(name='linear', nodes=[node_a, node_b, node_c])
        assert len(spec.nodes) == 3

    def test_valid_diamond_dag(self) -> None:
        """A -> [B, C] -> D passes validation."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')
        fn_c = MockTaskWrapperWithCtx(task_name='task_c')
        fn_d = MockTaskWrapper(task_name='task_d')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(function=fn_b, waits_for=[node_a])
        node_c = TaskNode(function=fn_c, waits_for=[node_a])
        node_d = TaskNode(function=fn_d, waits_for=[node_b, node_c])

        spec = WorkflowSpec(name='diamond', nodes=[node_a, node_b, node_c, node_d])
        assert len(spec.nodes) == 4

    def test_no_roots_raises(self) -> None:
        """All tasks have deps raises error with WORKFLOW_NO_ROOT_TASKS code."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')

        # Create circular dependency manually (both depend on each other)
        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(function=fn_b)

        # Manually set deps to create no-root scenario
        node_a.waits_for = [node_b]
        node_b.waits_for = [node_a]

        # Mutual deps trigger both no_roots and cycle → MultipleValidationErrors
        with pytest.raises(MultipleValidationErrors) as exc_info:
            WorkflowSpec(name='no_roots', nodes=[node_a, node_b])

        codes = [e.code for e in exc_info.value.report.refusals]
        assert HorsiesErrorCode.WORKFLOW_NO_ROOT_TASKS in codes
        assert HorsiesErrorCode.WORKFLOW_CYCLE_DETECTED in codes

    def test_cycle_detection_simple(self) -> None:
        """A -> B -> A raises MultipleValidationErrors with cycle and no-root codes."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(function=fn_b, waits_for=[node_a])

        # Create cycle: A waits for B
        node_a.waits_for = [node_b]

        with pytest.raises(MultipleValidationErrors) as exc_info:
            WorkflowSpec(name='cycle', nodes=[node_a, node_b])

        errors = exc_info.value.report.refusals
        codes = [e.code for e in errors]
        assert HorsiesErrorCode.WORKFLOW_NO_ROOT_TASKS in codes
        assert HorsiesErrorCode.WORKFLOW_CYCLE_DETECTED in codes

        cycle_error = next(e for e in errors if e.code == HorsiesErrorCode.WORKFLOW_CYCLE_DETECTED)
        assert 'task_a' in cycle_error.notes[0]
        assert 'task_b' in cycle_error.notes[0]

    def test_cycle_detection_indirect(self) -> None:
        """A -> B -> C -> A raises MultipleValidationErrors with cycle and no-root codes."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')
        fn_c = MockTaskWrapperWithCtx(task_name='task_c')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(function=fn_b, waits_for=[node_a])
        node_c = TaskNode(function=fn_c, waits_for=[node_b])

        # Create cycle: A waits for C
        node_a.waits_for = [node_c]

        with pytest.raises(MultipleValidationErrors) as exc_info:
            WorkflowSpec(name='indirect_cycle', nodes=[node_a, node_b, node_c])

        errors = exc_info.value.report.refusals
        codes = [e.code for e in errors]
        assert HorsiesErrorCode.WORKFLOW_NO_ROOT_TASKS in codes
        assert HorsiesErrorCode.WORKFLOW_CYCLE_DETECTED in codes

        cycle_error = next(e for e in errors if e.code == HorsiesErrorCode.WORKFLOW_CYCLE_DETECTED)
        assert 'task_a' in cycle_error.notes[0]
        assert 'task_b' in cycle_error.notes[0]
        assert 'task_c' in cycle_error.notes[0]

    def test_duplicate_waits_for_edge_is_not_a_cycle(self) -> None:
        """Duplicate waits_for refs are one graph edge, not a cycle.

        Regression: C1 / HRS-007 false positive
        (see ignored-content/audits/24-05-2026/claude.md).
        """
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(function=fn_b, waits_for=[node_a, node_a])

        spec = WorkflowSpec(name='duplicate_dep', nodes=[node_a, node_b])

        assert len(spec.nodes[1].waits_for) == 1
        assert spec.nodes[1].waits_for[0] is spec.nodes[0]

    def test_duplicate_waits_for_preserves_first_seen_order(self) -> None:
        """Mixed duplicates collapse to first-seen order, matching the helper's contract."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')
        fn_c = MockTaskWrapper(task_name='task_c')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(function=fn_b)
        node_c = TaskNode(function=fn_c, waits_for=[node_a, node_b, node_a])

        spec = WorkflowSpec(name='ordered_dupes', nodes=[node_a, node_b, node_c])

        deps = spec.nodes[2].waits_for
        assert len(deps) == 2
        assert deps[0] is spec.nodes[0]
        assert deps[1] is spec.nodes[1]

    def test_collect_dag_errors_robust_to_duplicate_waits_for(self) -> None:
        """_collect_dag_errors handles duplicate refs without relying on unique_node_refs.

        Constructs a valid spec, then bypasses the _isolate_inputs dedupe invariant
        by re-injecting duplicate refs post-construction. Proves the Kahn's-algorithm
        implementation is self-sufficient against duplicate edges.
        """
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(function=fn_b, waits_for=[node_a])

        spec = WorkflowSpec(name='post_construction_dupe', nodes=[node_a, node_b])

        # Bypass _freeze_graph + unique_node_refs to expose the algorithm
        # to duplicates directly.
        copied_b = spec.nodes[1]
        object.__setattr__(
            copied_b,
            'waits_for',
            (spec.nodes[0], spec.nodes[0], spec.nodes[0]),
        )

        errors = spec._collect_dag_errors()
        assert errors == []

    def test_invalid_dep_reference(self) -> None:
        """Dep not in tasks list raises WORKFLOW_INVALID_DEPENDENCY."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')
        fn_external = MockTaskWrapper(task_name='external')

        node_a = TaskNode(function=fn_a)
        node_external = TaskNode(function=fn_external)
        node_b = TaskNode(function=fn_b, waits_for=[node_external])

        # node_external is NOT in tasks list
        with pytest.raises(WorkflowValidationError, match='not in workflow') as exc_info:
            WorkflowSpec(name='invalid_dep', nodes=[node_a, node_b])

        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_INVALID_DEPENDENCY

    def test_args_from_not_in_waits_for(self) -> None:
        """args_from ref not in waits_for raises WORKFLOW_INVALID_ARGS_FROM."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')
        fn_c = MockTaskWrapperWithCtx(task_name='task_c')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(function=fn_b)
        # node_c has args_from pointing to node_a, but only waits_for node_b
        node_c = TaskNode(
            function=fn_c,
            waits_for=[node_b],
            args_from={'input': node_a},
        )

        with pytest.raises(WorkflowValidationError, match='not in waits_for') as exc_info:
            WorkflowSpec(name='bad_args_from', nodes=[node_a, node_b, node_c])

        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_INVALID_ARGS_FROM

    def test_workflow_context_from_not_in_waits_for(self) -> None:
        """ctx_from ref not in waits_for raises WORKFLOW_INVALID_CONTEXT_FROM."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')
        # Use MockTaskWrapperWithCtx so only the waits_for check fires
        # (not also CTX_PARAM_MISSING for lacking workflow_context param)
        fn_c = MockTaskWrapperWithCtx(task_name='task_c')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(function=fn_b)
        # node_c has workflow_context_from pointing to node_a, but only waits_for node_b
        node_c = TaskNode(
            function=fn_c,
            waits_for=[node_b],
            workflow_context_from=[node_a],
        )

        with pytest.raises(WorkflowValidationError, match='not in waits_for') as exc_info:
            WorkflowSpec(name='bad_ctx_from', nodes=[node_a, node_b, node_c])

        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_INVALID_CONTEXT_FROM

    def test_workflow_context_from_requires_workflow_ctx_param(self) -> None:
        """workflow_context_from requires workflow_context param → WORKFLOW_CONTEXT_PARAMETER_MISSING."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_with_ctx = MockTaskWrapperWithCtx(task_name='task_with_ctx')
        fn_b = MockTaskWrapper(task_name='task_b')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(
            function=fn_with_ctx,
            waits_for=[node_a],
            workflow_context_from=[node_a],
        )
        WorkflowSpec(name='ctx_param_ok', nodes=[node_a, node_b])

        node_c = TaskNode(
            function=fn_b,
            waits_for=[node_a],
            workflow_context_from=[node_a],
        )

        with pytest.raises(
            WorkflowValidationError, match='missing workflow_context param',
        ) as exc_info:
            WorkflowSpec(name='ctx_param_missing', nodes=[node_a, node_c])

        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_CONTEXT_PARAMETER_MISSING

    def test_tasknode_args_kw_rejected(self) -> None:
        """TaskNode constructor rejects args=... directly."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')

        node_a = TaskNode(function=fn_a)
        _ = node_a
        with pytest.raises(TypeError, match="unexpected keyword argument 'args'"):
            TaskNode(  # type: ignore[call-arg]
                function=fn_b,
                args=(1,),
                waits_for=[node_a],
                args_from={'input': node_a},
            )

    def test_subworkflow_args_kw_rejected(self) -> None:
        """SubWorkflowNode constructor rejects args=... directly."""
        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[int]):
            name = 'child_args_with_args_from'
            definition_key = _definition_key('child_args_with_args_from')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

        node_a = TaskNode(function=fn_a)
        _ = node_a
        with pytest.raises(TypeError, match="unexpected keyword argument 'args'"):
            SubWorkflowNode(  # type: ignore[call-arg]
                workflow_definition=ChildWorkflow,
                args=(1,),
                waits_for=[node_a],
                args_from={'value': node_a},
            )

    def test_subworkflow_params_require_overridden_build_with(self) -> None:
        """Default build_with cannot be parameterized via kwargs."""
        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[int]):
            name = 'child_default_build_with'
            definition_key = _definition_key('child_default_build_with')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

        child_node = SubWorkflowNode(
            workflow_definition=ChildWorkflow,
            kwargs={'x': 1},
        )

        with pytest.raises(WorkflowValidationError) as exc:
            WorkflowSpec(name='subworkflow_default_build_with_kwargs', nodes=[child_node])

        assert exc.value.code == HorsiesErrorCode.WORKFLOW_SUBWORKFLOW_PARAMS_REQUIRE_BUILD_WITH

    def test_subworkflow_inherited_default_build_with_requires_override(self) -> None:
        """Inherited default build_with must still reject runtime params (HRS-022)."""
        fn_a = MockTaskWrapper(task_name='task_a')

        class BaseChildWorkflow(WorkflowDefinition[int]):
            name = 'base_child_default_build_with'
            definition_key = _definition_key('base_child_default_build_with')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

        class InheritedDefaultWorkflow(BaseChildWorkflow):
            name = 'inherited_default_build_with'
            definition_key = _definition_key('inherited_default_build_with')
            child2 = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child2)

        child_node = SubWorkflowNode(
            workflow_definition=InheritedDefaultWorkflow,
            kwargs={'x': 1},
        )

        with pytest.raises(WorkflowValidationError) as exc:
            WorkflowSpec(
                name='subworkflow_inherited_default_build_with_kwargs',
                nodes=[child_node],
            )

        assert exc.value.code == HorsiesErrorCode.WORKFLOW_SUBWORKFLOW_PARAMS_REQUIRE_BUILD_WITH

    def test_subworkflow_default_build_with_no_params_allowed(self) -> None:
        """Default build_with remains valid when no params are passed."""
        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[int]):
            name = 'child_default_build_with_no_params'
            definition_key = _definition_key('child_default_build_with_no_params')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

        child_node = SubWorkflowNode(workflow_definition=ChildWorkflow)

        spec = WorkflowSpec(name='subworkflow_default_build_with_no_params_ok', nodes=[child_node])
        assert len(spec.nodes) == 1

    def test_subworkflow_inherited_custom_build_with_missing_param_rejected(self) -> None:
        """Inherited custom build_with keeps required-param validation (HRS-020)."""
        fn_a = MockTaskWrapper(task_name='task_a')

        class BaseChildWorkflow(WorkflowDefinition[int]):
            name = 'base_child_custom_build_with_missing'
            definition_key = _definition_key('base_child_custom_build_with_missing')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

            @classmethod
            def build_with(cls, app: Any, value: int) -> WorkflowSpec:
                _ = value
                return cls.build(app)

        class InheritedCustomWorkflow(BaseChildWorkflow):
            name = 'inherited_custom_build_with_missing'
            definition_key = _definition_key('inherited_custom_build_with_missing')
            child2 = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child2)

        child_node = SubWorkflowNode(
            workflow_definition=InheritedCustomWorkflow,
            kwargs={},
        )

        with pytest.raises(WorkflowValidationError) as exc:
            WorkflowSpec(
                name='subworkflow_inherited_custom_build_with_missing',
                nodes=[child_node],
            )

        assert exc.value.code == HorsiesErrorCode.WORKFLOW_MISSING_REQUIRED_PARAMS

    def test_subworkflow_inherited_custom_build_with_invalid_kwarg_rejected(self) -> None:
        """Inherited custom build_with keeps kwarg-key validation (HRS-019)."""
        fn_a = MockTaskWrapper(task_name='task_a')

        class BaseChildWorkflow(WorkflowDefinition[int]):
            name = 'base_child_custom_build_with_invalid_key'
            definition_key = _definition_key('base_child_custom_build_with_invalid_key')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

            @classmethod
            def build_with(cls, app: Any, value: int) -> WorkflowSpec:
                _ = value
                return cls.build(app)

        class InheritedCustomWorkflow(BaseChildWorkflow):
            name = 'inherited_custom_build_with_invalid_key'
            definition_key = _definition_key('inherited_custom_build_with_invalid_key')
            child2 = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child2)

        child_node = SubWorkflowNode(
            workflow_definition=InheritedCustomWorkflow,
            kwargs={'value': 1, 'typo': 2},
        )

        with pytest.raises(WorkflowValidationError) as exc:
            WorkflowSpec(
                name='subworkflow_inherited_custom_build_with_invalid_key',
                nodes=[child_node],
            )

        assert exc.value.code == HorsiesErrorCode.WORKFLOW_INVALID_KWARG_KEY

    def test_subworkflow_inherited_definition_key_rejected(self) -> None:
        """Concrete child workflow must declare its own definition_key."""
        fn_a = MockTaskWrapper(task_name='task_a')

        class BaseChildWorkflow(WorkflowDefinition[int]):
            name = 'base_child_inherited_definition_key'
            definition_key = _definition_key('base_child_inherited_definition_key')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

        class InheritedKeyWorkflow(BaseChildWorkflow):
            name = 'inherited_definition_key_child'
            definition_key = _definition_key('inherited_definition_key_child')
            child2 = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child2)

        delattr(InheritedKeyWorkflow, 'definition_key')

        child_node = SubWorkflowNode(workflow_definition=InheritedKeyWorkflow)

        with pytest.raises(WorkflowValidationError) as exc:
            WorkflowSpec(name='subworkflow_inherited_definition_key', nodes=[child_node])

        assert exc.value.code == HorsiesErrorCode.WORKFLOW_NO_DEFINITION_KEY

    def test_subworkflow_build_with_positional_args_constructor_rejected(self) -> None:
        """SubWorkflowNode constructor rejects args=... immediately."""
        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[int]):
            name = 'child_build_with_positional_rejected'
            definition_key = _definition_key('child_build_with_positional_rejected')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

            @classmethod
            def build_with(cls, app: Any, value: int) -> WorkflowSpec:
                _ = value
                return cls.build(app)

        with pytest.raises(TypeError, match="unexpected keyword argument 'args'"):
            SubWorkflowNode(  # type: ignore[call-arg]
                workflow_definition=ChildWorkflow,
                args=(1,),
                kwargs={'value': 2},
            )

    def test_mutated_subworkflow_positional_args_rejected_by_validator(self) -> None:
        """Validator rejects positional args even if set after construction."""
        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[int]):
            name = 'child_build_with_mutated_args'
            definition_key = _definition_key('child_build_with_mutated_args')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

            @classmethod
            def build_with(cls, app: Any, value: int) -> WorkflowSpec:
                _ = value
                return cls.build(app)

        child_node = SubWorkflowNode(workflow_definition=ChildWorkflow, kwargs={'value': 2})
        child_node.args = (1,)  # defensive validation path

        with pytest.raises(WorkflowValidationError) as exc:
            WorkflowSpec(name='subworkflow_mutated_positional', nodes=[child_node])

        assert exc.value.code == HorsiesErrorCode.WORKFLOW_POSITIONAL_ARGS_NOT_SUPPORTED

    def test_invalid_args_from_key_rejected(self) -> None:
        """args_from key must match function parameter name."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapperWithParams(task_name='task_b')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(
            function=fn_b,
            waits_for=[node_a],
            kwargs={'flag': True},
            args_from={'required': node_a, 'typo': node_a},
        )

        with pytest.raises(WorkflowValidationError) as exc:
            WorkflowSpec(name='invalid_args_from_key', nodes=[node_a, node_b])

        assert exc.value.code == HorsiesErrorCode.WORKFLOW_INVALID_KWARG_KEY

    def test_kwargs_args_from_overlap_rejected(self) -> None:
        """Overlapping kwargs and args_from keys raises HRS-021."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapperWithParams(task_name='task_b')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(
            function=fn_b,
            waits_for=[node_a],
            kwargs={'required': 42, 'flag': True},
            args_from={'required': node_a},
        )

        with pytest.raises(WorkflowValidationError) as exc:
            WorkflowSpec(name='overlap_rejected', nodes=[node_a, node_b])

        assert exc.value.code == HorsiesErrorCode.WORKFLOW_KWARGS_ARGS_FROM_OVERLAP

    def test_kwargs_args_from_disjoint_accepted(self) -> None:
        """Disjoint kwargs and args_from keys pass validation."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapperWithParams(task_name='task_b')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(
            function=fn_b,
            waits_for=[node_a],
            kwargs={'flag': True},
            args_from={'required': node_a},
        )

        spec = WorkflowSpec(name='disjoint_ok', nodes=[node_a, node_b])
        assert len(spec.nodes) == 2

    def test_args_from_type_mismatch_rejected(self) -> None:
        """args_from source ok-type must match consumer TaskOutcome ok-type."""
        fn_a = MockTaskWrapperInt(task_name='task_a_int')
        fn_b = MockTaskWrapperWithStringResultParam(task_name='task_b_expects_str')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(
            function=fn_b,
            waits_for=[node_a],
            kwargs={'flag': True},
            args_from={'required': node_a},
        )

        with pytest.raises(WorkflowValidationError) as exc:
            WorkflowSpec(name='args_from_type_mismatch', nodes=[node_a, node_b])

        assert exc.value.code == HorsiesErrorCode.WORKFLOW_ARGS_FROM_TYPE_MISMATCH

    def test_args_from_requires_outcome_param_annotation(self) -> None:
        """args_from target param must be annotated as TaskOutcome[OkT, TaskError]."""
        fn_a = MockTaskWrapperInt(task_name='task_a_int')
        fn_b = MockTaskWrapperWithRawParam(task_name='task_b_raw_param')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(
            function=fn_b,
            waits_for=[node_a],
            kwargs={'flag': True},
            args_from={'required': node_a},
        )

        with pytest.raises(WorkflowValidationError) as exc:
            WorkflowSpec(name='args_from_raw_param', nodes=[node_a, node_b])

        assert exc.value.code == HorsiesErrorCode.WORKFLOW_ARGS_FROM_TYPE_MISMATCH

    def test_args_from_type_match_accepted(self) -> None:
        """args_from passes when producer and consumer TaskOutcome ok-types match."""
        fn_a = MockTaskWrapperInt(task_name='task_a_int')
        fn_b = MockTaskWrapperWithParams(task_name='task_b_expects_int')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(
            function=fn_b,
            waits_for=[node_a],
            kwargs={'flag': True},
            args_from={'required': node_a},
        )

        spec = WorkflowSpec(name='args_from_type_match', nodes=[node_a, node_b])
        assert len(spec.nodes) == 2

    def test_subworkflow_kwargs_args_from_overlap_rejected(self) -> None:
        """SubWorkflowNode with overlapping kwargs and args_from raises HRS-021."""
        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[int]):
            name = 'child_overlap'
            definition_key = _definition_key('child_overlap')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

            @classmethod
            def build_with(cls, app: Any, *, value: int) -> WorkflowSpec:
                _ = value
                return cls.build(app)

        node_a = TaskNode(function=fn_a)
        child_node = SubWorkflowNode(
            workflow_definition=ChildWorkflow,
            waits_for=[node_a],
            kwargs={'value': 10},
            args_from={'value': node_a},
        )

        with pytest.raises(WorkflowValidationError) as exc:
            WorkflowSpec(
                name='subworkflow_overlap',
                nodes=[node_a, child_node],
            )

        assert exc.value.code == HorsiesErrorCode.WORKFLOW_KWARGS_ARGS_FROM_OVERLAP

    def test_tasknode_positional_args_constructor_rejected(self) -> None:
        """TaskNode constructor rejects args=... immediately."""
        fn_a = MockTaskWrapperWithParams(task_name='task_a')
        with pytest.raises(TypeError, match="unexpected keyword argument 'args'"):
            TaskNode(function=fn_a, args=(1,), kwargs={'flag': True})  # type: ignore[call-arg]

    def test_mutated_tasknode_positional_args_rejected_by_validator(self) -> None:
        """Validator rejects positional args even if set after construction."""
        fn_a = MockTaskWrapperWithParams(task_name='task_a')
        node_a = TaskNode(function=fn_a, kwargs={'required': 1, 'flag': True})
        node_a.args = (1,)  # defensive validation path

        with pytest.raises(WorkflowValidationError) as exc:
            WorkflowSpec(name='mutated_positional_args', nodes=[node_a])

        assert exc.value.code == HorsiesErrorCode.WORKFLOW_POSITIONAL_ARGS_NOT_SUPPORTED

    def test_from_node_marker_in_direct_kwargs_rejected(self) -> None:
        """Raw from_node() marker in TaskNode kwargs is rejected."""
        fn_a = MockTaskWrapper(task_name='producer')
        fn_b = MockTaskWrapper(task_name='consumer')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(
            function=fn_b,
            waits_for=[node_a],
            kwargs={'payload': from_node(node_a)},
        )

        with pytest.raises(WorkflowValidationError) as exc:
            WorkflowSpec(name='marker_in_kwargs', nodes=[node_a, node_b])

        assert exc.value.code == HorsiesErrorCode.WORKFLOW_INVALID_ARGS_FROM

    def test_missing_required_params_rejected(self) -> None:
        """Missing required parameters raises validation error."""
        fn_a = MockTaskWrapperWithParams(task_name='task_a')
        node_a = TaskNode(function=fn_a)

        with pytest.raises(WorkflowValidationError) as exc:
            WorkflowSpec(name='missing_required', nodes=[node_a])

        assert exc.value.code == HorsiesErrorCode.WORKFLOW_MISSING_REQUIRED_PARAMS

    def test_required_workflow_meta_treated_as_injected(self) -> None:
        """Required workflow_meta is treated as auto-injected by validator."""
        fn_a = MockTaskWrapperWithRequiredMeta(task_name='task_requires_meta')
        node_a = TaskNode(function=fn_a)

        # Should not raise WORKFLOW_MISSING_REQUIRED_PARAMS
        spec = WorkflowSpec(name='required_workflow_meta_ok', nodes=[node_a])
        assert len(spec.nodes) == 1

    def test_subworkflow_missing_required_params_rejected(self) -> None:
        """SubWorkflowNode build_with required params must be provided."""
        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[int]):
            name = 'child_missing_required'
            definition_key = _definition_key('child_missing_required')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

            @classmethod
            def build_with(cls, app, *, source: str) -> WorkflowSpec:
                _ = source
                return cls.build(app)

        child_node = SubWorkflowNode(
            workflow_definition=ChildWorkflow,
        )

        with pytest.raises(WorkflowValidationError) as exc:
            WorkflowSpec(name='subworkflow_missing_required', nodes=[child_node])

        assert exc.value.code == HorsiesErrorCode.WORKFLOW_MISSING_REQUIRED_PARAMS

    def test_subworkflow_invalid_kwargs_key_rejected(self) -> None:
        """SubWorkflowNode kwargs keys must match build_with signature."""
        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[int]):
            name = 'child_invalid_kwargs'
            definition_key = _definition_key('child_invalid_kwargs')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

            @classmethod
            def build_with(cls, app, *, source: str) -> WorkflowSpec:
                _ = source
                return cls.build(app)

        child_node = SubWorkflowNode(
            workflow_definition=ChildWorkflow,
            kwargs={'source': 'ok', 'typo': 'bad'},
        )

        with pytest.raises(WorkflowValidationError) as exc:
            WorkflowSpec(name='subworkflow_invalid_kwargs', nodes=[child_node])

        assert exc.value.code == HorsiesErrorCode.WORKFLOW_INVALID_KWARG_KEY

    def test_subworkflow_invalid_args_from_key_rejected(self) -> None:
        """SubWorkflowNode args_from keys must match build_with signature."""
        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[int]):
            name = 'child_invalid_args_from'
            definition_key = _definition_key('child_invalid_args_from')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

            @classmethod
            def build_with(cls, app, *, source: str) -> WorkflowSpec:
                _ = source
                return cls.build(app)

        node_a = TaskNode(function=fn_a)
        child_node = SubWorkflowNode(
            workflow_definition=ChildWorkflow,
            waits_for=[node_a],
            kwargs={'source': 'ok'},
            args_from={'typo': node_a},
        )

        with pytest.raises(WorkflowValidationError) as exc:
            WorkflowSpec(name='subworkflow_invalid_args_from', nodes=[node_a, child_node])

        assert exc.value.code == HorsiesErrorCode.WORKFLOW_INVALID_KWARG_KEY

    def test_subworkflow_args_from_type_mismatch_rejected(self) -> None:
        """SubWorkflowNode args_from must match build_with TaskOutcome ok-type annotations."""
        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[int]):
            name = 'child_type_mismatch'
            definition_key = _definition_key('child_type_mismatch')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

            @classmethod
            def build_with(
                cls, app: Any, *, source: TaskOutcome[str, TaskError]
            ) -> WorkflowSpec:
                _ = source
                return cls.build(app)

        node_a = TaskNode(function=MockTaskWrapperInt(task_name='producer_int'))
        child_node = SubWorkflowNode(
            workflow_definition=ChildWorkflow,
            waits_for=[node_a],
            args_from={'source': node_a},
        )

        with pytest.raises(WorkflowValidationError) as exc:
            WorkflowSpec(name='subworkflow_args_from_type_mismatch', nodes=[node_a, child_node])

        assert exc.value.code == HorsiesErrorCode.WORKFLOW_ARGS_FROM_TYPE_MISMATCH

    def test_a_kwargs_catch_all_takes_nothing_from_a_node(self) -> None:
        """A catch-all has no declared type, so no key binds to it."""
        fn_a = MockTaskWrapperWithKwargs(task_name='task_a')
        node_a = TaskNode(
            function=fn_a,
            kwargs={'unknown': 1, 'another': 2},
        )

        with pytest.raises(WorkflowValidationError) as exc:
            WorkflowSpec(name='kwargs_task', nodes=[node_a])

        assert exc.value.code == HorsiesErrorCode.WORKFLOW_INVALID_KWARG_KEY

    def test_subworkflow_kwargs_rejected_for_untyped_build_with(self) -> None:
        """A key that reaches `**kwargs` of a build_with is an invalid key: each
        kwarg must bind to a typed, named parameter."""
        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[int]):
            name = 'child_kwargs_build_with'
            definition_key = _definition_key('child_kwargs_build_with')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

            @classmethod
            def build_with(cls, app, **kwargs: Any) -> WorkflowSpec:
                _ = kwargs
                return cls.build(app)

        child_node = SubWorkflowNode(
            workflow_definition=ChildWorkflow,
            kwargs={'unknown': 1},
            args_from={},
        )

        with pytest.raises(WorkflowValidationError) as exc:
            WorkflowSpec(name='subworkflow_kwargs_ok', nodes=[child_node])
        assert exc.value.code == HorsiesErrorCode.WORKFLOW_INVALID_KWARG_KEY

    def test_subworkflow_cycle_detection_allows_same_name_distinct_definitions(self) -> None:
        """Same workflow name in distinct definitions is not a cycle."""
        fn_leaf = MockTaskWrapper(task_name='same_name_leaf')

        class SameNameLeafWorkflow(WorkflowDefinition[int]):
            name = 'same_name_child'
            definition_key = _definition_key('same_name_leaf')
            leaf = TaskNode(function=fn_leaf)

        class SameNameParentWorkflow(WorkflowDefinition[int]):
            name = 'same_name_child'
            definition_key = _definition_key('same_name_parent')
            child = SubWorkflowNode(workflow_definition=SameNameLeafWorkflow)

        parent_node = SubWorkflowNode(workflow_definition=SameNameParentWorkflow)

        WorkflowSpec(name='same_name_distinct_definitions', nodes=[parent_node])

    def test_subworkflow_cycle_detection_does_not_skip_same_name_cycle(self) -> None:
        """Visited same-name definitions must not hide a real later cycle."""
        fn_safe = MockTaskWrapper(task_name='same_name_safe_leaf')

        class SafeSharedNameWorkflow(WorkflowDefinition[int]):
            name = 'shared_workflow_name'
            definition_key = _definition_key('safe_shared_name')
            leaf = TaskNode(function=fn_safe)

        class CyclicSharedNameWorkflow(WorkflowDefinition[int]):
            name = 'shared_workflow_name'
            definition_key = _definition_key('cyclic_shared_name')

        class CycleMiddleWorkflow(WorkflowDefinition[int]):
            name = 'cycle_middle'
            definition_key = _definition_key('cycle_middle')
            child = SubWorkflowNode(workflow_definition=CyclicSharedNameWorkflow)

        CyclicSharedNameWorkflow._workflow_nodes = [
            ('middle', SubWorkflowNode(workflow_definition=CycleMiddleWorkflow)),
        ]

        safe_node = SubWorkflowNode(workflow_definition=SafeSharedNameWorkflow)
        cyclic_node = SubWorkflowNode(workflow_definition=CyclicSharedNameWorkflow)

        with pytest.raises(WorkflowValidationError) as exc_info:
            WorkflowSpec(name='same_name_cycle_not_skipped', nodes=[safe_node, cyclic_node])

        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_CYCLE_DETECTED

    def test_output_not_in_workflow(self) -> None:
        """output task not in tasks raises HRS-011."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_external = MockTaskWrapper(task_name='external')

        node_a = TaskNode(function=fn_a)
        node_external = TaskNode(function=fn_external)

        with pytest.raises(WorkflowValidationError, match='not in workflow') as exc_info:
            WorkflowSpec(name='bad_output', nodes=[node_a], output=node_external)

        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_INVALID_OUTPUT

    def test_index_assignment(self) -> None:
        """index assigned based on list position."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')
        fn_c = MockTaskWrapper(task_name='task_c')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(function=fn_b, waits_for=[node_a])
        node_c = TaskNode(function=fn_c, waits_for=[node_b])

        spec = WorkflowSpec(name='indexed', nodes=[node_a, node_b, node_c])

        assert spec.nodes[0].index == 0
        assert spec.nodes[1].index == 1
        assert spec.nodes[2].index == 2

    def test_node_id_auto_assigned(self) -> None:
        """node_id is auto-assigned when not provided."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(function=fn_b, waits_for=[node_a])

        spec = WorkflowSpec(name='node_id_auto', nodes=[node_a, node_b])
        assert spec.nodes[0].node_id == 'node_id_auto:0'
        assert spec.nodes[1].node_id == 'node_id_auto:1'

    def test_node_id_duplicate_raises(self) -> None:
        """Duplicate node_id raises WORKFLOW_DUPLICATE_NODE_ID."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')

        node_a = TaskNode(function=fn_a, node_id='dup')
        node_b = TaskNode(function=fn_b, node_id='dup')

        with pytest.raises(WorkflowValidationError, match='duplicate node_id') as exc_info:
            WorkflowSpec(name='dup_ids', nodes=[node_a, node_b])

        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_DUPLICATE_NODE_ID

    def test_node_id_invalid_characters_raises(self) -> None:
        """Invalid node_id characters raise WORKFLOW_INVALID_NODE_ID."""
        fn_a = MockTaskWrapper(task_name='task_a')
        node_a = TaskNode(function=fn_a, node_id='bad id')

        with pytest.raises(
            WorkflowValidationError, match='contains invalid characters',
        ) as exc_info:
            WorkflowSpec(name='bad_id', nodes=[node_a])

        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_INVALID_NODE_ID

    def test_success_policy_empty_cases_raises(self) -> None:
        """SuccessPolicy with empty cases list raises HRS-012."""
        fn_a = MockTaskWrapper(task_name='task_a')
        node_a = TaskNode(function=fn_a)

        policy = SuccessPolicy(cases=[])

        with pytest.raises(WorkflowValidationError, match='at least one SuccessCase') as exc_info:
            WorkflowSpec(name='empty_cases', nodes=[node_a], success_policy=policy)

        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_INVALID_SUCCESS_POLICY

    def test_success_policy_empty_required_raises(self) -> None:
        """SuccessCase with empty required list raises HRS-012."""
        fn_a = MockTaskWrapper(task_name='task_a')
        node_a = TaskNode(function=fn_a)

        policy = SuccessPolicy(cases=[SuccessCase(required=[])])

        with pytest.raises(WorkflowValidationError, match='has no required tasks') as exc_info:
            WorkflowSpec(name='empty_required', nodes=[node_a], success_policy=policy)

        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_INVALID_SUCCESS_POLICY

    def test_success_policy_invalid_task_raises(self) -> None:
        """SuccessCase referencing task not in workflow raises HRS-012."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(function=fn_b)  # Not in tasks list

        policy = SuccessPolicy(cases=[SuccessCase(required=[node_b])])

        with pytest.raises(WorkflowValidationError, match='not in workflow') as exc_info:
            WorkflowSpec(
                name='invalid_policy_task', nodes=[node_a], success_policy=policy
            )

        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_INVALID_SUCCESS_POLICY

    def test_success_policy_valid(self) -> None:
        """Valid success policy passes validation."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(function=fn_b)

        policy = SuccessPolicy(
            cases=[SuccessCase(required=[node_a])],
            optional=[node_b],
        )

        spec = WorkflowSpec(
            name='valid_policy',
            nodes=[node_a, node_b],
            success_policy=policy,
        )
        assert spec.success_policy is not None
        assert len(spec.success_policy.cases) == 1

    def test_quorum_missing_min_success_raises(self) -> None:
        """join='quorum' without min_success raises error."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(
            function=fn_b,
            waits_for=[node_a],
            join='quorum',
            # min_success not set
        )

        with pytest.raises(WorkflowValidationError, match='min_success is not set') as exc_info:
            WorkflowSpec(name='quorum_no_min', nodes=[node_a, node_b])
        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_INVALID_JOIN

    def test_quorum_min_success_too_high_raises(self) -> None:
        """min_success exceeding dependency count raises error."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(
            function=fn_b,
            waits_for=[node_a],
            join='quorum',
            min_success=5,  # Only 1 dep, but min_success is 5
        )

        with pytest.raises(WorkflowValidationError, match='exceeds dependency count') as exc_info:
            WorkflowSpec(name='quorum_too_high', nodes=[node_a, node_b])
        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_INVALID_JOIN

    def test_quorum_min_success_zero_raises(self) -> None:
        """min_success < 1 raises error."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(
            function=fn_b,
            waits_for=[node_a],
            join='quorum',
            min_success=0,
        )

        with pytest.raises(WorkflowValidationError, match='must be >= 1') as exc_info:
            WorkflowSpec(name='quorum_zero', nodes=[node_a, node_b])
        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_INVALID_JOIN

    def test_all_join_with_min_success_raises(self) -> None:
        """min_success set with join='all' raises error."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(
            function=fn_b,
            waits_for=[node_a],
            join='all',
            min_success=1,  # Invalid - min_success only for quorum
        )

        with pytest.raises(
            WorkflowValidationError, match="only used with join='quorum'"
        ) as exc_info:
            WorkflowSpec(name='all_with_min', nodes=[node_a, node_b])
        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_INVALID_JOIN

    def test_any_join_with_min_success_raises(self) -> None:
        """min_success set with join='any' raises error."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(
            function=fn_b,
            waits_for=[node_a],
            join='any',
            min_success=1,  # Invalid - min_success only for quorum
        )

        with pytest.raises(
            WorkflowValidationError, match="only used with join='quorum'"
        ) as exc_info:
            WorkflowSpec(name='any_with_min', nodes=[node_a, node_b])
        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_INVALID_JOIN

    def test_any_join_args_from_without_default_raises(self) -> None:
        """join='any' + args_from targeting a no-default param is rejected.

        With a non-'all' join the source may not be terminal when the node
        becomes ready, so the kwarg may not be injected — a required
        parameter would crash with a TypeError depending on completion
        order.
        """
        fn_a = MockTaskWrapperInt(task_name='task_a_int')
        fn_b = MockTaskWrapperWithParams(task_name='task_b_required')

        node_a = TaskNode(function=fn_a)
        node_c = TaskNode(function=MockTaskWrapperInt(task_name='task_c_int'))
        node_b = TaskNode(
            function=fn_b,
            waits_for=[node_a, node_c],
            kwargs={'flag': True},
            args_from={'required': node_a},
            join='any',
        )

        with pytest.raises(
            WorkflowValidationError, match='has no default'
        ) as exc_info:
            WorkflowSpec(
                name='any_args_from_no_default',
                nodes=[node_a, node_c, node_b],
            )
        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_INVALID_JOIN

    def test_any_join_args_from_with_default_accepted(self) -> None:
        """join='any' + args_from is supported when the param has a default."""
        fn_a = MockTaskWrapperInt(task_name='task_a_int')
        fn_b = MockTaskWrapperWithOptionalParam(task_name='task_b_optional')

        node_a = TaskNode(function=fn_a)
        node_c = TaskNode(function=MockTaskWrapperInt(task_name='task_c_int'))
        node_b = TaskNode(
            function=fn_b,
            waits_for=[node_a, node_c],
            args_from={'maybe_result': node_a},
            join='any',
        )

        spec = WorkflowSpec(
            name='any_args_from_with_default',
            nodes=[node_a, node_c, node_b],
        )
        assert spec.nodes[2].join == 'any'

    def test_valid_quorum_join(self) -> None:
        """Valid quorum configuration passes validation."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')
        fn_c = MockTaskWrapper(task_name='task_c')
        fn_d = MockTaskWrapper(task_name='task_d')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(function=fn_b)
        node_c = TaskNode(function=fn_c)
        node_d = TaskNode(
            function=fn_d,
            waits_for=[node_a, node_b, node_c],
            join='quorum',
            min_success=2,  # 2 out of 3
        )

        spec = WorkflowSpec(name='valid_quorum', nodes=[node_a, node_b, node_c, node_d])
        assert spec.nodes[3].join == 'quorum'
        assert spec.nodes[3].min_success == 2

    def test_valid_any_join(self) -> None:
        """Valid any join configuration passes validation."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')
        fn_c = MockTaskWrapper(task_name='task_c')

        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(function=fn_b)
        node_c = TaskNode(
            function=fn_c,
            waits_for=[node_a, node_b],
            join='any',
        )

        spec = WorkflowSpec(name='valid_any', nodes=[node_a, node_b, node_c])
        assert spec.nodes[2].join == 'any'
        assert spec.nodes[2].min_success is None


# =============================================================================
# WorkflowContext Tests
# =============================================================================


@pytest.mark.unit
class TestWorkflowContext:
    """Tests for WorkflowContext with type-safe result_for(node) access."""

    def test_from_serialized_reconstruction(self) -> None:
        """from_serialized() creates valid WorkflowContext."""
        result_0: TaskOutcome[int, TaskError] = Succeeded(42)
        results_by_node_id: dict[str, TaskOutcome[Any, TaskError]] = {'node-0': result_0}

        ctx = WorkflowContext.from_serialized(
            workflow_id='wf-123',
            node_index=2,
            task_name='my_task',
            results_by_node_id=results_by_node_id,
        )

        assert ctx.workflow_id == 'wf-123'
        assert ctx.node_index == 2
        assert ctx.task_name == 'my_task'

    def test_result_for_returns_correct_result(self) -> None:
        """result_for(node) returns the correct TaskOutcome."""
        result_0: TaskOutcome[int, TaskError] = Succeeded(42)
        results_by_node_id: dict[str, TaskOutcome[Any, TaskError]] = {'node-0': result_0}

        ctx = WorkflowContext.from_serialized(
            workflow_id='wf-123',
            node_index=1,
            task_name='consumer',
            results_by_node_id=results_by_node_id,
        )

        # Create a mock node with node_id set
        mock_task = MockTaskWrapper('producer')
        node: TaskNode[int] = TaskNode(function=mock_task)
        node.node_id = 'node-0'  # Simulate WorkflowSpec having assigned node_id

        result = ctx.result_for(node)
        assert result == Succeeded(42)

    def test_result_for_node_key(self) -> None:
        """result_for(NodeKey) returns the correct TaskOutcome."""
        result_0: TaskOutcome[int, TaskError] = Succeeded(7)
        ctx = WorkflowContext.from_serialized(
            workflow_id='wf-123',
            node_index=1,
            task_name='consumer',
            results_by_node_id={'node-0': result_0},
        )

        key = NodeKey[int]('node-0')
        result = ctx.result_for(key)
        assert result == Succeeded(7)

    def test_result_for_accepts_subworkflow_node(self) -> None:
        """result_for(node) accepts a SubWorkflowNode and returns its terminal
        outcome (the type signature must allow it — pyright previously
        refused what the runtime accepts)."""
        result_0: TaskOutcome[int, TaskError] = Succeeded(99)
        ctx = WorkflowContext.from_serialized(
            workflow_id='wf-123',
            node_index=1,
            task_name='consumer',
            results_by_node_id={'sub-node': result_0},
        )

        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[int]):
            name = 'child_result_for'
            definition_key = _definition_key('child_result_for')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

        node: SubWorkflowNode[int] = SubWorkflowNode(
            workflow_definition=ChildWorkflow, node_id='sub-node',
        )

        result = ctx.result_for(node)
        assert result == Succeeded(99)

    def test_model_dump_round_trips_results(self) -> None:
        """model_dump() preserves dependency results through model_validate()."""
        result_0: TaskOutcome[int, TaskError] = Succeeded(42)
        ctx = WorkflowContext.from_serialized(
            workflow_id='wf-123',
            node_index=1,
            task_name='consumer',
            results_by_node_id={'node-0': result_0},
        )

        dumped = ctx.model_dump()
        assert dumped['results_by_node_id']['node-0'] is result_0

        restored = WorkflowContext.model_validate(dumped)
        restored_result = restored.result_for(NodeKey[int]('node-0'))
        assert restored_result == Succeeded(42)

    def test_model_dump_json_mode_raises_not_implemented(self) -> None:
        """Strict-serde phase 7: model_dump(mode='json') is dropped.

        WorkflowContext can't carry a wire form because per-result
        ok_type lives at the engine/worker boundary, not on the model.
        Reconstruction is via from_serialized with pre-typed TaskOutcome
        values.
        """
        ctx = WorkflowContext.from_serialized(
            workflow_id='wf-123',
            node_index=1,
            task_name='consumer',
            results_by_node_id={'node-0': Succeeded(42)},
        )

        with pytest.raises(NotImplementedError, match='not supported under strict-serde'):
            ctx.model_dump(mode='json')

        with pytest.raises(NotImplementedError, match='not supported under strict-serde'):
            ctx.model_dump_json()

    def test_result_for_raises_on_missing_id(self) -> None:
        """result_for(node) raises RuntimeError if node has no node_id."""
        ctx = WorkflowContext.from_serialized(
            workflow_id='wf-123',
            node_index=1,
            task_name='consumer',
            results_by_node_id={},
        )

        mock_task = MockTaskWrapper('producer')
        node: TaskNode[int] = TaskNode(function=mock_task)
        # node.node_id is None (not assigned)

        with pytest.raises(
            WorkflowContextMissingId, match='TaskNode node_id is not set'
        ) as raised:
            ctx.result_for(node)
        assert raised.value.code is ContractCode.WORKFLOW_CONTEXT_MISSING_ID

    def test_result_for_raises_on_missing_result(self) -> None:
        """result_for(node) raises NodeNotInContext (NODE_NOT_IN_CONTEXT) if the
        node has an id and its result is not in context."""
        ctx = WorkflowContext.from_serialized(
            workflow_id='wf-123',
            node_index=1,
            task_name='consumer',
            results_by_node_id={},  # Empty
        )

        mock_task = MockTaskWrapper('producer')
        node: TaskNode[int] = TaskNode(function=mock_task)
        node.node_id = 'node-0'

        with pytest.raises(NodeNotInContext, match='not in workflow context') as raised:
            ctx.result_for(node)
        assert raised.value.code is ContractCode.NODE_NOT_IN_CONTEXT

    def test_has_result(self) -> None:
        """has_result(node) returns True if result exists."""
        result_0: TaskOutcome[int, TaskError] = Succeeded(42)
        ctx = WorkflowContext.from_serialized(
            workflow_id='wf-123',
            node_index=1,
            task_name='consumer',
            results_by_node_id={'node-0': result_0},
        )

        mock_task = MockTaskWrapper('producer')
        node_with_result: TaskNode[int] = TaskNode(function=mock_task)
        node_with_result.node_id = 'node-0'

        node_without_result: TaskNode[int] = TaskNode(function=mock_task)
        node_without_result.node_id = 'node-99'

        node_no_index: TaskNode[int] = TaskNode(function=mock_task)
        # node_no_index.node_id is None

        assert ctx.has_result(node_with_result) is True
        assert ctx.has_result(node_without_result) is False
        assert ctx.has_result(node_no_index) is False


# =============================================================================
# WorkflowMetadata Tests
# =============================================================================


@pytest.mark.unit
class TestWorkflowMetadata:
    """Tests for WorkflowMetadata dataclass."""

    def test_workflow_meta_creation(self) -> None:
        """WorkflowMetadata can be created with all fields."""
        meta = WorkflowMetadata(
            workflow_id='wf-123',
            node_index=5,
            task_name='my_task',
        )

        assert meta.workflow_id == 'wf-123'
        assert meta.node_index == 5
        assert meta.task_name == 'my_task'


# =============================================================================
# Enum Tests
# =============================================================================


@pytest.mark.unit
class TestEnums:
    """Tests for workflow enums."""

    def test_workflow_status_values(self) -> None:
        """All status values exist."""
        assert WorkflowStatus.PENDING == 'PENDING'
        assert WorkflowStatus.RUNNING == 'RUNNING'
        assert WorkflowStatus.COMPLETED == 'COMPLETED'
        assert WorkflowStatus.FAILED == 'FAILED'
        assert WorkflowStatus.PAUSED == 'PAUSED'
        assert WorkflowStatus.CANCELLED == 'CANCELLED'

    def test_workflow_task_status_values(self) -> None:
        """All task status values exist."""
        assert WorkflowNodeStatus.PENDING == 'PENDING'
        assert WorkflowNodeStatus.READY == 'READY'
        assert WorkflowNodeStatus.ENQUEUED == 'ENQUEUED'
        assert WorkflowNodeStatus.RUNNING == 'RUNNING'
        assert WorkflowNodeStatus.COMPLETED == 'COMPLETED'
        assert WorkflowNodeStatus.FAILED == 'FAILED'
        assert WorkflowNodeStatus.SKIPPED == 'SKIPPED'

    def test_on_error_values(self) -> None:
        """FAIL and PAUSE exist."""
        assert OnError.FAIL == 'fail'
        assert OnError.PAUSE == 'pause'


# =============================================================================
# WorkflowDefinition Tests
# =============================================================================


@pytest.mark.unit
class TestWorkflowDefinition:
    """Tests for WorkflowDefinition class-based workflow definition."""

    def test_basic_workflow_definition(self) -> None:
        """Basic class-based workflow definition builds WorkflowSpec."""
        from horsies.core.models.workflow import WorkflowDefinition
        from horsies.core.app import Horsies
        from horsies.core.models.app import AppConfig
        from horsies.core.models.broker import PostgresConfig

        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')

        class SimpleWorkflow(WorkflowDefinition[NoWorkflowOutput]):
            name = 'simple'
            definition_key = _definition_key('simple_workflow')
            fetch = TaskNode(function=fn_a, kwargs={'payload': 1})
            process = TaskNode(function=fn_b, waits_for=[fetch], args_from={'data': fetch})

        # Create minimal app (no broker connection needed for build)
        app = Horsies(
            config=AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=PostgresConfig(
                    database_url='postgresql://test:test@localhost/test'
                ),
            )
        )

        spec = SimpleWorkflow.build(app)

        assert spec.name == 'simple'
        assert len(spec.nodes) == 2
        assert spec.on_error == OnError.FAIL

    def test_node_id_from_attribute_name(self) -> None:
        """node_id is auto-assigned from attribute name."""
        from horsies.core.models.workflow import WorkflowDefinition
        from horsies.core.app import Horsies
        from horsies.core.models.app import AppConfig
        from horsies.core.models.broker import PostgresConfig

        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')

        class NodeIdWorkflow(WorkflowDefinition[NoWorkflowOutput]):
            name = 'node_id_test'
            definition_key = _definition_key('node_id_workflow')
            fetch = TaskNode(function=fn_a)
            parse = TaskNode(function=fn_b, waits_for=[fetch])

        app = Horsies(
            config=AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=PostgresConfig(
                    database_url='postgresql://test:test@localhost/test'
                ),
            )
        )

        spec = NodeIdWorkflow.build(app)

        # node_id should be attribute name, not workflow_name:index
        assert spec.nodes[0].node_id == 'fetch'
        assert spec.nodes[1].node_id == 'parse'

    def test_explicit_node_id_preserved(self) -> None:
        """Explicit node_id is not overwritten."""
        from horsies.core.models.workflow import WorkflowDefinition
        from horsies.core.app import Horsies
        from horsies.core.models.app import AppConfig
        from horsies.core.models.broker import PostgresConfig

        fn_a = MockTaskWrapper(task_name='task_a')

        class ExplicitIdWorkflow(WorkflowDefinition[NoWorkflowOutput]):
            name = 'explicit_id'
            definition_key = _definition_key('explicit_id_workflow')
            fetch = TaskNode(function=fn_a, node_id='my_custom_id')

        app = Horsies(
            config=AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=PostgresConfig(
                    database_url='postgresql://test:test@localhost/test'
                ),
            )
        )

        spec = ExplicitIdWorkflow.build(app)

        assert spec.nodes[0].node_id == 'my_custom_id'

    def test_config_output_names_a_class_body_node(self) -> None:
        """config.output can name a node of the same class body."""
        from horsies.core.models.workflow import WorkflowDefinition
        from horsies.core.app import Horsies
        from horsies.core.models.app import AppConfig
        from horsies.core.models.broker import PostgresConfig

        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')

        class OutputWorkflow(WorkflowDefinition):
            name = 'output_test'
            definition_key = _definition_key('output_workflow')
            fetch = TaskNode(function=fn_a)
            process = TaskNode(function=fn_b, waits_for=[fetch])

            config = WorkflowDefinitionConfig(output=process)

        app = Horsies(
            config=AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=PostgresConfig(
                    database_url='postgresql://test:test@localhost/test'
                ),
            )
        )

        spec = OutputWorkflow.build(app)

        assert spec.output is not None
        assert spec.output.task_name == 'task_b'

    def test_config_on_error_sets_error_policy(self) -> None:
        """config.on_error sets the error policy."""
        from horsies.core.models.workflow import WorkflowDefinition
        from horsies.core.app import Horsies
        from horsies.core.models.app import AppConfig
        from horsies.core.models.broker import PostgresConfig

        fn_a = MockTaskWrapper(task_name='task_a')

        class PauseWorkflow(WorkflowDefinition[NoWorkflowOutput]):
            name = 'pause_test'
            definition_key = _definition_key('pause_workflow')
            fetch = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(on_error=OnError.PAUSE)

        app = Horsies(
            config=AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=PostgresConfig(
                    database_url='postgresql://test:test@localhost/test'
                ),
            )
        )

        spec = PauseWorkflow.build(app)

        assert spec.on_error == OnError.PAUSE

    def test_missing_name_raises(self) -> None:
        """Missing name attribute raises WorkflowValidationError."""
        from horsies.core.models.workflow import WorkflowDefinition
        from horsies.core.app import Horsies
        from horsies.core.models.app import AppConfig
        from horsies.core.models.broker import PostgresConfig

        fn_a = MockTaskWrapper(task_name='task_a')

        class NoNameWorkflow(WorkflowDefinition[NoWorkflowOutput]):
            definition_key = _definition_key('no_name_workflow')
            # name not defined
            fetch = TaskNode(function=fn_a)

        app = Horsies(
            config=AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=PostgresConfig(
                    database_url='postgresql://test:test@localhost/test'
                ),
            )
        )

        with pytest.raises(WorkflowValidationError, match="must define a 'name'") as exc_info:
            NoNameWorkflow.build(app)
        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_NO_NAME

    def test_no_tasks_raises(self) -> None:
        """No TaskNode attributes raises WorkflowValidationError."""
        from horsies.core.models.workflow import WorkflowDefinition
        from horsies.core.app import Horsies
        from horsies.core.models.app import AppConfig
        from horsies.core.models.broker import PostgresConfig

        class EmptyWorkflow(WorkflowDefinition[NoWorkflowOutput]):
            name = 'empty'
            definition_key = _definition_key('empty_workflow')
            # No TaskNode attributes

        app = Horsies(
            config=AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=PostgresConfig(
                    database_url='postgresql://test:test@localhost/test'
                ),
            )
        )

        with pytest.raises(WorkflowValidationError, match='has no TaskNode') as exc_info:
            EmptyWorkflow.build(app)
        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_NO_NODES

    def test_missing_definition_key_raises(self) -> None:
        """WorkflowDefinition must declare an explicit definition_key."""
        from horsies.core.models.workflow import WorkflowDefinition
        from horsies.core.app import Horsies
        from horsies.core.models.app import AppConfig
        from horsies.core.models.broker import PostgresConfig

        fn_a = MockTaskWrapper(task_name='task_a')

        class MissingTypeWorkflow(WorkflowDefinition[NoWorkflowOutput]):
            name = 'missing_type'
            fetch = TaskNode(function=fn_a)

        app = Horsies(
            config=AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=PostgresConfig(
                    database_url='postgresql://test:test@localhost/test'
                ),
            )
        )

        with pytest.raises(WorkflowValidationError, match="definition_key") as exc_info:
            MissingTypeWorkflow.build(app)
        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_NO_DEFINITION_KEY

    def test_duplicate_task_function_allowed(self) -> None:
        """Same task function can be used multiple times."""
        from horsies.core.models.workflow import WorkflowDefinition
        from horsies.core.app import Horsies
        from horsies.core.models.app import AppConfig
        from horsies.core.models.broker import PostgresConfig

        fn_fetch = MockTaskWrapper(task_name='fetch')

        class MultiFetchWorkflow(WorkflowDefinition[NoWorkflowOutput]):
            name = 'multi_fetch'
            definition_key = _definition_key('multi_fetch_workflow')
            fetch_a = TaskNode(function=fn_fetch, kwargs={'url': 'url_a'})
            fetch_b = TaskNode(function=fn_fetch, kwargs={'url': 'url_b'})
            fetch_c = TaskNode(function=fn_fetch, kwargs={'url': 'url_c'})

        app = Horsies(
            config=AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=PostgresConfig(
                    database_url='postgresql://test:test@localhost/test'
                ),
            )
        )

        spec = MultiFetchWorkflow.build(app)

        assert len(spec.nodes) == 3
        # Each gets unique node_id from attribute name
        assert spec.nodes[0].node_id == 'fetch_a'
        assert spec.nodes[1].node_id == 'fetch_b'
        assert spec.nodes[2].node_id == 'fetch_c'

    def test_workflow_context_from_supported(self) -> None:
        """workflow_context_from works in class-based definition."""
        from horsies.core.app import Horsies
        from horsies.core.models.app import AppConfig
        from horsies.core.models.broker import PostgresConfig

        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')
        # fn_c must accept workflow_context since audit_node uses workflow_context_from
        fn_c = MockTaskWrapperWithCtx(task_name='task_c')

        # Define nodes outside so we can reference them in waits_for and workflow_context_from
        fetch_node = TaskNode(function=fn_a)
        parse_node = TaskNode(function=fn_b, waits_for=[fetch_node])
        # audit waits for both fetch and parse so workflow_context_from is valid
        audit_node = TaskNode(
            function=fn_c,
            waits_for=[fetch_node, parse_node],
            workflow_context_from=[fetch_node, parse_node],
        )

        class CtxWorkflow(WorkflowDefinition[NoWorkflowOutput]):
            name = 'ctx_test'
            definition_key = _definition_key('ctx_workflow')
            fetch = fetch_node
            parse = parse_node
            audit = audit_node

        app = Horsies(
            config=AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=PostgresConfig(
                    database_url='postgresql://test:test@localhost/test'
                ),
            )
        )

        spec = CtxWorkflow.build(app)

        assert spec.nodes[2].workflow_context_from is not None
        assert len(spec.nodes[2].workflow_context_from) == 2


# =============================================================================
# Workflow Output Type Mismatch Tests (HRS-025)
# =============================================================================


@pytest.mark.unit
class TestWorkflowOutputTypeMismatch:
    """Tests for _validate_workflow_generic_output_match (HRS-025)."""

    @staticmethod
    def _make_app() -> Any:
        from horsies.core.app import Horsies
        from horsies.core.models.app import AppConfig
        from horsies.core.models.broker import PostgresConfig

        return Horsies(
            config=AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=PostgresConfig(
                    database_url='postgresql://test:test@localhost/test',
                ),
            ),
        )

    def test_matching_output_type_accepted(self) -> None:
        """WorkflowDefinition[int] with TaskNode producing int passes."""
        fn_int = MockTaskWrapperInt(task_name='producer_int')
        app = self._make_app()

        class IntWorkflow(WorkflowDefinition[int]):
            name = 'int_workflow'
            definition_key = _definition_key('int_workflow')
            produce = TaskNode(function=fn_int)

            config = WorkflowDefinitionConfig(output=produce)

        # Should not raise
        spec = IntWorkflow.build(app)
        assert spec.output is not None

    def test_mismatched_output_type_rejected(self) -> None:
        """WorkflowDefinition[int] with TaskNode producing str raises HRS-025."""
        fn_str = MockTaskWrapper(task_name='producer_str', task_ok_type=str)
        app = self._make_app()

        class MismatchWorkflow(WorkflowDefinition[int]):
            name = 'mismatch_workflow'
            definition_key = _definition_key('mismatch_workflow')
            produce = TaskNode(function=fn_str)

            config = WorkflowDefinitionConfig(output=produce)

        with pytest.raises(WorkflowValidationError) as exc:
            MismatchWorkflow.build(app)

        err = exc.value
        assert err.code == HorsiesErrorCode.WORKFLOW_OUTPUT_TYPE_MISMATCH
        assert 'int' in err.message
        assert 'str' in err.message

    def test_no_generic_parameter_skips_validation(self) -> None:
        """WorkflowDefinition without generic skips output type check."""
        fn_str = MockTaskWrapper(task_name='producer_str', task_ok_type=str)
        app = self._make_app()

        class UntypedWorkflow(WorkflowDefinition):
            name = 'untyped_workflow'
            definition_key = _definition_key('untyped_workflow')
            produce = TaskNode(function=fn_str)

            config = WorkflowDefinitionConfig(output=produce)

        # Should not raise — no generic to compare against
        spec = UntypedWorkflow.build(app)
        assert spec.output is not None

    def test_any_output_type_skips_validation(self) -> None:
        """WorkflowDefinition[Any] with any output skips check."""
        fn_str = MockTaskWrapper(task_name='producer_str', task_ok_type=str)
        app = self._make_app()

        class AnyWorkflow(WorkflowDefinition[Any]):
            name = 'any_workflow'
            definition_key = _definition_key('any_workflow')
            produce = TaskNode(function=fn_str)

            config = WorkflowDefinitionConfig(output=produce)

        # Should not raise — Any is compatible with everything
        spec = AnyWorkflow.build(app)
        assert spec.output is not None

    def test_concrete_output_type_requires_config_output(self) -> None:
        """WorkflowDefinition[int] without config.output is rejected."""
        fn_a = MockTaskWrapper(task_name='task_a')
        app = self._make_app()

        class NoOutputWorkflow(WorkflowDefinition[int]):
            name = 'no_output_workflow'
            definition_key = _definition_key('no_output_workflow')
            task_a = TaskNode(function=fn_a)

        with pytest.raises(WorkflowValidationError) as exc:
            NoOutputWorkflow.build(app)

        err = exc.value
        assert err.code == HorsiesErrorCode.WORKFLOW_OUTPUT_TYPE_MISMATCH
        assert 'config.output' in err.message
        assert 'int' in err.message

    def test_no_workflow_output_type_allows_outputless_definition(self) -> None:
        """WorkflowDefinition[NoWorkflowOutput] may omit config.output."""
        fn_a = MockTaskWrapper(task_name='task_a')
        app = self._make_app()

        class NoOutputWorkflow(WorkflowDefinition[NoWorkflowOutput]):
            name = 'no_workflow_output_workflow'
            definition_key = _definition_key('no_workflow_output_workflow')
            task_a = TaskNode(function=fn_a)

        spec = NoOutputWorkflow.build(app)
        assert spec.output is None

    def test_none_output_type_is_refused_for_an_outputless_definition(self) -> None:
        """None is a value that a node returns: it does not declare the absence of an output."""
        fn_a = MockTaskWrapper(task_name='task_a')
        app = self._make_app()

        class NoneOutputWorkflow(WorkflowDefinition[None]):
            name = 'none_output_workflow'
            definition_key = _definition_key('none_output_workflow')
            task_a = TaskNode(function=fn_a)

        with pytest.raises(WorkflowValidationError) as exc:
            NoneOutputWorkflow.build(app)

        assert exc.value.code == HorsiesErrorCode.WORKFLOW_OUTPUT_TYPE_MISMATCH
        assert exc.value.help_text is not None
        assert 'NoWorkflowOutput' in exc.value.help_text

    def test_any_output_type_is_refused_for_an_outputless_definition(self) -> None:
        """WorkflowDefinition[Any] without config.output is refused."""
        fn_a = MockTaskWrapper(task_name='task_a')
        app = self._make_app()

        class AnyOutputWorkflow(WorkflowDefinition[Any]):
            name = 'any_outputless_workflow'
            definition_key = _definition_key('any_outputless_workflow')
            task_a = TaskNode(function=fn_a)

        with pytest.raises(WorkflowValidationError) as exc:
            AnyOutputWorkflow.build(app)

        assert exc.value.code == HorsiesErrorCode.WORKFLOW_OUTPUT_TYPE_MISMATCH
        assert 'Any' in exc.value.message
        assert exc.value.help_text is not None
        assert 'NoWorkflowOutput' in exc.value.help_text

    def test_no_generic_is_refused_for_an_outputless_definition(self) -> None:
        """A subclass with no generic parameter and no config.output is refused."""
        fn_a = MockTaskWrapper(task_name='task_a')
        app = self._make_app()

        class UndeclaredWorkflow(WorkflowDefinition):  # pyright: ignore[reportMissingTypeArgument]
            name = 'undeclared_outputless_workflow'
            definition_key = _definition_key('undeclared_outputless_workflow')
            task_a = TaskNode(function=fn_a)

        with pytest.raises(WorkflowValidationError) as exc:
            UndeclaredWorkflow.build(app)

        assert exc.value.code == HorsiesErrorCode.WORKFLOW_OUTPUT_TYPE_MISMATCH
        assert 'no generic parameter' in exc.value.message
        assert exc.value.help_text is not None
        assert 'NoWorkflowOutput' in exc.value.help_text

    def test_subclass_compatible_output_accepted(self) -> None:
        """Subclass of declared type is compatible."""
        from pydantic import BaseModel

        class Base(BaseModel):
            value: int

        class Derived(Base):
            extra: str

        fn_derived = MockTaskWrapper(task_name='producer_derived', task_ok_type=Derived)
        app = self._make_app()

        class SubclassWorkflow(WorkflowDefinition[Base]):
            name = 'subclass_workflow'
            definition_key = _definition_key('subclass_workflow')
            produce = TaskNode(function=fn_derived)

            config = WorkflowDefinitionConfig(output=produce)

        # Derived is subclass of Base — should pass
        spec = SubclassWorkflow.build(app)
        assert spec.output is not None


# =============================================================================
# WorkflowDefinitionConfig Tests (HRS-033)
# =============================================================================


@pytest.mark.unit
class TestWorkflowDefinitionConfig:
    """The ``config`` class attribute and its class-creation check (HRS-033)."""

    @staticmethod
    def _make_app() -> Any:
        from pydantic import SecretStr

        from horsies.core.app import Horsies
        from horsies.core.models.app import AppConfig
        from horsies.core.models.broker import PostgresConfig

        return Horsies(
            config=AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=PostgresConfig(
                    database_url=SecretStr('postgresql://test:test@localhost/test'),
                ),
            ),
        )

    def test_no_config_gives_no_output_and_fail_policy(self) -> None:
        """A class without config gets the default WorkflowDefinitionConfig."""
        fn_a = MockTaskWrapper(task_name='task_a')

        class DefaultWorkflow(WorkflowDefinition[NoWorkflowOutput]):
            name = 'default_config'
            definition_key = _definition_key('default_config')
            fetch = TaskNode(function=fn_a)

        spec = DefaultWorkflow.build(self._make_app())

        assert DefaultWorkflow.config == WorkflowDefinitionConfig()
        assert spec.output is None
        assert spec.on_error == OnError.FAIL
        assert spec.success_policy is None

    def test_subclass_inherits_parent_config(self) -> None:
        """A subclass without its own config uses the parent's config."""
        fn_a = MockTaskWrapper(task_name='task_a')

        class ParentWorkflow(WorkflowDefinition[NoWorkflowOutput]):
            name = 'parent_config'
            definition_key = _definition_key('parent_config')
            fetch = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(on_error=OnError.PAUSE)

        class ChildWorkflow(ParentWorkflow):
            name = 'child_inherits_config'
            definition_key = _definition_key('child_inherits_config')
            other = TaskNode(function=fn_a)

        spec = ChildWorkflow.build(self._make_app())

        assert ChildWorkflow.config is ParentWorkflow.config
        assert spec.on_error == OnError.PAUSE

    def test_nested_meta_class_is_refused_at_class_creation(self) -> None:
        """A nested class Meta raises HRS-033 when the class is created, before build()."""
        fn_a = MockTaskWrapper(task_name='task_a')

        with pytest.raises(WorkflowValidationError) as exc_info:

            class OldStyleWorkflow(WorkflowDefinition[None]):
                name = 'old_style_meta'
                definition_key = _definition_key('old_style_meta')
                fetch = TaskNode(function=fn_a)

                class Meta:
                    on_error = OnError.PAUSE

            _ = OldStyleWorkflow  # not reached: class creation raises

        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_INVALID_DEFINITION_CONFIG
        assert "OldStyleWorkflow' defines 'Meta'" in exc_info.value.message
        assert 'config = WorkflowDefinitionConfig(...)' in exc_info.value.message

    def test_meta_attribute_that_is_not_a_class_is_refused(self) -> None:
        """Any attribute named Meta is refused, not only a nested class."""
        from types import SimpleNamespace

        fn_a = MockTaskWrapper(task_name='task_a')

        with pytest.raises(WorkflowValidationError) as exc_info:

            class NamespaceMetaWorkflow(WorkflowDefinition[None]):
                name = 'namespace_meta'
                definition_key = _definition_key('namespace_meta')
                fetch = TaskNode(function=fn_a)
                Meta = SimpleNamespace(on_error=OnError.PAUSE)

            _ = NamespaceMetaWorkflow  # not reached: class creation raises

        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_INVALID_DEFINITION_CONFIG

    def test_meta_from_a_mixin_base_is_refused(self) -> None:
        """A Meta that a non-workflow base class defines is refused too."""
        fn_a = MockTaskWrapper(task_name='task_a')

        class OptionsMixin:
            class Meta:
                on_error = OnError.PAUSE

        with pytest.raises(WorkflowValidationError) as exc_info:

            class MixinWorkflow(OptionsMixin, WorkflowDefinition[None]):
                name = 'mixin_meta'
                definition_key = _definition_key('mixin_meta')
                fetch = TaskNode(function=fn_a)

            _ = MixinWorkflow  # not reached: class creation raises

        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_INVALID_DEFINITION_CONFIG

    def test_config_that_is_not_a_definition_config_is_refused(self) -> None:
        """config of another type raises HRS-033 at class creation and names the type."""
        fn_a = MockTaskWrapper(task_name='task_a')

        with pytest.raises(WorkflowValidationError) as exc_info:

            class WrongConfigWorkflow(WorkflowDefinition[None]):
                name = 'wrong_config'
                definition_key = _definition_key('wrong_config')
                fetch = TaskNode(function=fn_a)

                config = {'on_error': OnError.PAUSE}  # type: ignore[assignment]

            _ = WrongConfigWorkflow  # not reached: class creation raises

        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_INVALID_DEFINITION_CONFIG
        assert "sets 'config' to dict, not WorkflowDefinitionConfig" in exc_info.value.message

    def test_config_is_frozen(self) -> None:
        """WorkflowDefinitionConfig fields cannot be reassigned."""
        from dataclasses import FrozenInstanceError

        config: WorkflowDefinitionConfig[None] = WorkflowDefinitionConfig(on_error=OnError.PAUSE)

        with pytest.raises(FrozenInstanceError):
            config.on_error = OnError.FAIL  # type: ignore[misc]


# =============================================================================
# Multi-Error Collection Tests
# =============================================================================


@pytest.mark.unit
class TestMultiErrorWorkflowCollection:
    """Tests for phase-gated error collection in WorkflowSpec."""

    def test_cycle_collects_no_roots_and_cycle(self) -> None:
        """Circular DAG collects both 'no roots' and 'cycle' errors."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')
        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(function=fn_b)
        node_a.waits_for = [node_b]
        node_b.waits_for = [node_a]

        with pytest.raises(MultipleValidationErrors) as exc_info:
            WorkflowSpec(name='cycle_test', nodes=[node_a, node_b])

        errors = exc_info.value.report.refusals
        assert len(errors) == 2
        messages = [e.message for e in errors]
        assert 'no root tasks found' in messages
        assert 'cycle detected in workflow DAG' in messages

    def test_multiple_join_errors_collected(self) -> None:
        """Multiple tasks with bad join settings are all reported."""
        fn_root = MockTaskWrapper(task_name='root')
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')
        root = TaskNode(function=fn_root)
        node_a = TaskNode(function=fn_a, waits_for=[root], join='quorum')  # missing min_success
        node_b = TaskNode(function=fn_b, waits_for=[root], join='all', min_success=3)  # min_success on 'all'

        with pytest.raises(MultipleValidationErrors) as exc_info:
            WorkflowSpec(name='bad_joins', nodes=[root, node_a, node_b])

        errors = exc_info.value.report.refusals
        assert len(errors) == 2

    def test_node_id_errors_gate_remaining_validation(self) -> None:
        """Node ID errors prevent subsequent validation from running."""
        fn_a = MockTaskWrapper(task_name='task_a')
        # Explicitly set an invalid node_id
        node_a = TaskNode(function=fn_a, node_id='invalid chars!')

        with pytest.raises(WorkflowValidationError, match='invalid characters'):
            WorkflowSpec(name='bad_id', nodes=[node_a])

    def test_duplicate_node_ids_collected(self) -> None:
        """Multiple duplicate node_id errors are collected."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')
        fn_c = MockTaskWrapper(task_name='task_c')
        node_a = TaskNode(function=fn_a, node_id='shared')
        node_b = TaskNode(function=fn_b, node_id='shared')
        node_c = TaskNode(function=fn_c, node_id='shared')

        with pytest.raises(HorsiesError, match='duplicate node_id'):
            WorkflowSpec(name='dup_ids', nodes=[node_a, node_b, node_c])

    def test_single_error_preserves_original_type(self) -> None:
        """Single workflow validation error preserves original type."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_b = MockTaskWrapper(task_name='task_b')
        node_a = TaskNode(function=fn_a)
        node_b = TaskNode(function=fn_b, waits_for=[node_a])
        # args_from ref not in waits_for — single error
        fn_c = MockTaskWrapper(task_name='task_c')
        node_c = TaskNode(
            function=fn_c,
            waits_for=[node_b],
            args_from={'input': node_a},
        )

        with pytest.raises(WorkflowValidationError, match='not in waits_for'):
            WorkflowSpec(name='single_err', nodes=[node_a, node_b, node_c])

    def test_kwargs_args_from_overlap_does_not_mask_type_errors(self) -> None:
        """A kwargs/args_from overlap must not suppress type-checking of other keys.

        Regression: a single overlapping key used to short-circuit the entire
        node's args_from type validation, so users only saw the type error
        after first removing the overlap (multi-round discovery).
        """
        producer = MockTaskWrapperInt(task_name='producer_int')
        consumer = MockTaskWrapperWithParams(task_name='consumer')

        node_a = TaskNode(function=producer)
        node_b = TaskNode(
            function=consumer,
            waits_for=[node_a],
            kwargs={'required': 42},  # overlaps with args_from key below
            # 'required' overlaps; 'flag' is bool (not TaskOutcome) -> type mismatch
            args_from={'required': node_a, 'flag': node_a},
        )

        with pytest.raises(MultipleValidationErrors) as exc_info:
            WorkflowSpec(name='overlap_no_mask', nodes=[node_a, node_b])

        codes = {e.code for e in exc_info.value.report.refusals}
        assert HorsiesErrorCode.WORKFLOW_KWARGS_ARGS_FROM_OVERLAP in codes
        assert HorsiesErrorCode.WORKFLOW_ARGS_FROM_TYPE_MISMATCH in codes

    def test_non_dependency_args_from_source_does_not_mask_type_errors(self) -> None:
        """A non-dependency args_from source must not suppress type-checking of other keys.

        Regression: a single args_from key pointing outside waits_for used to
        short-circuit the entire node's type validation, hiding type errors on
        the node's dependency-sourced keys until the wiring was fixed.
        """
        dep = MockTaskWrapperInt(task_name='dep_int')
        orphan = MockTaskWrapperInt(task_name='orphan_int')
        consumer = MockTaskWrapperWithParams(task_name='consumer')

        node_dep = TaskNode(function=dep)
        node_orphan = TaskNode(function=orphan)  # in tasks, but not in consumer.waits_for
        node_b = TaskNode(
            function=consumer,
            waits_for=[node_dep],
            # 'flag' source is a dependency but bool-typed -> type mismatch;
            # 'required' source is the orphan -> WORKFLOW_INVALID_ARGS_FROM
            args_from={'flag': node_dep, 'required': node_orphan},
        )

        with pytest.raises(MultipleValidationErrors) as exc_info:
            WorkflowSpec(name='nondep_no_mask', nodes=[node_dep, node_orphan, node_b])

        codes = {e.code for e in exc_info.value.report.refusals}
        assert HorsiesErrorCode.WORKFLOW_INVALID_ARGS_FROM in codes
        assert HorsiesErrorCode.WORKFLOW_ARGS_FROM_TYPE_MISMATCH in codes


# =============================================================================
# TaskNode.key() and SubWorkflowNode.key() Tests
# =============================================================================


@pytest.mark.unit
class TestNodeKey:
    """Tests for TaskNode.key() and SubWorkflowNode.key() methods."""

    def test_tasknode_key_returns_node_key(self) -> None:
        """TaskNode.key() returns NodeKey with correct node_id."""
        fn = MockTaskWrapper(task_name='task_a')
        node = TaskNode(function=fn, node_id='my-node')

        key = node.key()

        assert isinstance(key, NodeKey)
        assert key.node_id == 'my-node'

    def test_tasknode_key_raises_when_node_id_none(self) -> None:
        """TaskNode.key() raises WorkflowValidationError if node_id is None."""
        fn = MockTaskWrapper(task_name='task_a')
        node = TaskNode(function=fn)
        # node_id is None by default

        with pytest.raises(WorkflowValidationError, match='node_id is not set'):
            node.key()

    def test_subworkflow_node_key_returns_node_key(self) -> None:
        """SubWorkflowNode.key() returns NodeKey with correct node_id."""
        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[int]):
            name = 'child_key_test'
            definition_key = _definition_key('child_key_test')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

        node = SubWorkflowNode(workflow_definition=ChildWorkflow, node_id='sub-node')

        key = node.key()

        assert isinstance(key, NodeKey)
        assert key.node_id == 'sub-node'

    def test_subworkflow_node_key_raises_when_node_id_none(self) -> None:
        """SubWorkflowNode.key() raises WorkflowValidationError if node_id is None."""
        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[int]):
            name = 'child_key_none'
            definition_key = _definition_key('child_key_none')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

        node = SubWorkflowNode(workflow_definition=ChildWorkflow)
        # node_id is None by default

        with pytest.raises(WorkflowValidationError, match='node_id is not set'):
            node.key()


# =============================================================================
# SubWorkflowNode Construction Tests
# =============================================================================


@pytest.mark.unit
class TestSubWorkflowNode:
    """Tests for SubWorkflowNode dataclass."""

    def test_defaults(self) -> None:
        """Default values for optional fields."""
        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[int]):
            name = 'child_defaults'
            definition_key = _definition_key('child_defaults')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

        node = SubWorkflowNode(workflow_definition=ChildWorkflow)

        assert node.args == ()
        assert node.kwargs == {}
        assert node.waits_for == []
        assert node.args_from == {}
        assert node.workflow_context_from is None
        assert node.join == 'all'
        assert node.min_success is None
        assert node.allow_failed_dependencies is False
        assert node.index is None
        assert node.node_id is None

    def test_workflow_name_property(self) -> None:
        """workflow_name property returns workflow_definition.name."""
        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[int]):
            name = 'my_child_workflow'
            definition_key = _definition_key('my_child_workflow')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

        node = SubWorkflowNode(workflow_definition=ChildWorkflow)

        assert node.workflow_name == 'my_child_workflow'


# =============================================================================
# WorkflowContext summary_for / has_summary Tests
# =============================================================================


@pytest.mark.unit
class TestWorkflowContextSummary:
    """Tests for WorkflowContext.summary_for() and has_summary()."""

    def test_summary_for_returns_correct_summary(self) -> None:
        """summary_for(node) returns the correct SubWorkflowSummary."""
        summary = SubWorkflowSummary(
            status=WorkflowStatus.COMPLETED,
            output=42,
            total_nodes=3,
            completed_nodes=3,
            failed_nodes=0,
            skipped_nodes=0,
        )

        ctx = WorkflowContext.from_serialized(
            workflow_id='wf-123',
            node_index=1,
            task_name='consumer',
            results_by_node_id={},
            summaries_by_node_id={'sub-node': summary},
        )

        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[int]):
            name = 'child_summary'
            definition_key = _definition_key('child_summary')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

        node = SubWorkflowNode(workflow_definition=ChildWorkflow, node_id='sub-node')

        result = ctx.summary_for(node)

        assert result.status == WorkflowStatus.COMPLETED
        assert result.output == 42
        assert result.total_nodes == 3

    def test_summary_for_decodes_pydantic_output(self) -> None:
        """Strict-serde phase 6+: ``summary_for`` decodes the raw output
        slot against the child workflow's declared ``OkT`` generic.

        Pre-fix this used a bare ``cast`` — callers reading
        ``summary.output`` on a Pydantic-typed child saw a raw dict and
        had to manually re-validate. Now the dict is materialized via
        the declared type.
        """
        from pydantic import BaseModel

        class ChildOutput(BaseModel):
            count: int
            label: str

        # Raw output as the engine would store it (JSON-decoded dict).
        raw_output: dict[str, Any] = {'count': 3, 'label': 'done'}
        summary = SubWorkflowSummary(
            status=WorkflowStatus.COMPLETED,
            output=raw_output,
            total_nodes=1,
            completed_nodes=1,
            failed_nodes=0,
            skipped_nodes=0,
        )

        ctx = WorkflowContext.from_serialized(
            workflow_id='wf-decode-pydantic',
            node_index=0,
            task_name='consumer',
            results_by_node_id={},
            summaries_by_node_id={'sub-node': summary},
        )

        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[ChildOutput]):
            name = 'child_pydantic_output'
            definition_key = _definition_key('child_pydantic_output')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

        node = SubWorkflowNode(
            workflow_definition=ChildWorkflow, node_id='sub-node',
        )

        result = ctx.summary_for(node)

        # Decoded — caller sees the typed Pydantic instance.
        assert isinstance(result.output, ChildOutput)
        assert result.output.count == 3
        assert result.output.label == 'done'

    def test_summary_for_passes_through_when_ok_type_is_any(self) -> None:
        """``WorkflowDefinition[Any]`` keeps the legacy raw passthrough."""
        raw_output: dict[str, Any] = {'arbitrary': 'value'}
        summary = SubWorkflowSummary(
            status=WorkflowStatus.COMPLETED,
            output=raw_output,
            total_nodes=1,
            completed_nodes=1,
            failed_nodes=0,
            skipped_nodes=0,
        )

        ctx = WorkflowContext.from_serialized(
            workflow_id='wf-any-output',
            node_index=0,
            task_name='consumer',
            results_by_node_id={},
            summaries_by_node_id={'sub-node': summary},
        )

        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[Any]):
            name = 'child_any_output'
            definition_key = _definition_key('child_any_output')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

        node = SubWorkflowNode(
            workflow_definition=ChildWorkflow, node_id='sub-node',
        )

        result = ctx.summary_for(node)
        assert result.output == raw_output

    def test_summary_for_returns_fresh_instance_no_mutation(self) -> None:
        """``summary_for`` must not mutate the stored raw summary.

        The decoded typed value lives on the returned instance only;
        callers reading the underlying ``WorkflowContext._summaries_by_id``
        afterward still see the raw payload.
        """
        from pydantic import BaseModel

        class ChildOutput(BaseModel):
            count: int

        raw_output: dict[str, Any] = {'count': 7}
        summary = SubWorkflowSummary(
            status=WorkflowStatus.COMPLETED,
            output=raw_output,
            total_nodes=1,
            completed_nodes=1,
            failed_nodes=0,
            skipped_nodes=0,
        )

        ctx = WorkflowContext.from_serialized(
            workflow_id='wf-no-mutation',
            node_index=0,
            task_name='consumer',
            results_by_node_id={},
            summaries_by_node_id={'sub-node': summary},
        )

        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[ChildOutput]):
            name = 'child_no_mutation'
            definition_key = _definition_key('child_no_mutation')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

        node = SubWorkflowNode(
            workflow_definition=ChildWorkflow, node_id='sub-node',
        )

        decoded = ctx.summary_for(node)
        assert isinstance(decoded.output, ChildOutput)
        # Stored raw summary is untouched.
        assert summary.output == raw_output
        assert summary.output is raw_output
        # Fresh instance returned.
        assert decoded is not summary

    def test_summary_for_none_output_passes_through(self) -> None:
        """``output=None`` (failed/no-output child) survives unchanged
        even when a typed ``OkT`` is declared."""
        from pydantic import BaseModel

        class ChildOutput(BaseModel):
            count: int

        summary = SubWorkflowSummary(
            status=WorkflowStatus.FAILED,
            output=None,
            total_nodes=1,
            completed_nodes=0,
            failed_nodes=1,
            skipped_nodes=0,
            error_summary='child failed',
        )

        ctx = WorkflowContext.from_serialized(
            workflow_id='wf-none-output',
            node_index=0,
            task_name='consumer',
            results_by_node_id={},
            summaries_by_node_id={'sub-node': summary},
        )

        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[ChildOutput]):
            name = 'child_none_output'
            definition_key = _definition_key('child_none_output')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

        node = SubWorkflowNode(
            workflow_definition=ChildWorkflow, node_id='sub-node',
        )

        result = ctx.summary_for(node)
        assert result.output is None
        assert result.status == WorkflowStatus.FAILED

    def test_model_dump_round_trips_summaries(self) -> None:
        """model_dump() preserves subworkflow summaries through model_validate()."""
        summary = SubWorkflowSummary(
            status=WorkflowStatus.COMPLETED,
            output=42,
            total_nodes=3,
            completed_nodes=3,
            failed_nodes=0,
            skipped_nodes=0,
        )

        ctx = WorkflowContext.from_serialized(
            workflow_id='wf-123',
            node_index=1,
            task_name='consumer',
            results_by_node_id={},
            summaries_by_node_id={'sub-node': summary},
        )

        dumped = ctx.model_dump()
        assert dumped['summaries_by_node_id']['sub-node'] is summary

        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[int]):
            name = 'child_summary_dump'
            definition_key = _definition_key('child_summary_dump')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

        node = SubWorkflowNode(workflow_definition=ChildWorkflow, node_id='sub-node')
        restored = WorkflowContext.model_validate(dumped)

        restored_summary = restored.summary_for(node)
        assert restored_summary.status == WorkflowStatus.COMPLETED
        assert restored_summary.output == 42
        assert restored_summary.total_nodes == 3

    def test_model_dump_json_summaries_raises_not_implemented(self) -> None:
        """Strict-serde phase 7: model_dump(mode='json') drops legacy
        ``__dataclass__`` envelope emission for SubWorkflowSummary too.

        The summary side previously round-tripped via SubWorkflowSummary.from_json
        on a legacy ``__dataclass__`` envelope. Reconstruction now happens
        via from_serialized with pre-typed SubWorkflowSummary instances.
        """
        summary = SubWorkflowSummary(
            status=WorkflowStatus.COMPLETED,
            output=42,
            total_nodes=3,
            completed_nodes=3,
            failed_nodes=0,
            skipped_nodes=0,
        )

        ctx = WorkflowContext.from_serialized(
            workflow_id='wf-123',
            node_index=1,
            task_name='consumer',
            results_by_node_id={},
            summaries_by_node_id={'sub-node': summary},
        )

        with pytest.raises(NotImplementedError, match='not supported under strict-serde'):
            ctx.model_dump(mode='json')

        # ``model_dump()`` (python mode) preserves identity — the canonical
        # way callers should access summaries in-process.
        dumped = ctx.model_dump()
        assert dumped['summaries_by_node_id']['sub-node'] is summary

        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[int]):
            name = 'child_summary_json_dump'
            definition_key = _definition_key('child_summary_json_dump')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

        node = SubWorkflowNode(workflow_definition=ChildWorkflow, node_id='sub-node')
        restored = WorkflowContext.model_validate(dumped)

        restored_summary = restored.summary_for(node)
        assert restored_summary.status == WorkflowStatus.COMPLETED
        assert restored_summary.output == 42
        assert restored_summary.total_nodes == 3

    def test_summary_for_raises_on_missing_node_id(self) -> None:
        """summary_for(node) raises RuntimeError if node_id is None."""
        ctx = WorkflowContext.from_serialized(
            workflow_id='wf-123',
            node_index=1,
            task_name='consumer',
            results_by_node_id={},
        )

        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[int]):
            name = 'child_no_id'
            definition_key = _definition_key('child_no_id')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

        node = SubWorkflowNode(workflow_definition=ChildWorkflow)
        # node_id is None

        with pytest.raises(RuntimeError, match='node_id is not set'):
            ctx.summary_for(node)

    def test_summary_for_raises_on_missing_summary(self) -> None:
        """summary_for(node) raises NodeNotInContext if the summary is not in
        context."""
        ctx = WorkflowContext.from_serialized(
            workflow_id='wf-123',
            node_index=1,
            task_name='consumer',
            results_by_node_id={},
            summaries_by_node_id={},
        )

        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[int]):
            name = 'child_missing'
            definition_key = _definition_key('child_missing')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

        node = SubWorkflowNode(workflow_definition=ChildWorkflow, node_id='sub-node')

        with pytest.raises(NodeNotInContext, match='not in workflow context') as raised:
            ctx.summary_for(node)
        assert raised.value.code is ContractCode.NODE_NOT_IN_CONTEXT

    def test_has_summary_true(self) -> None:
        """has_summary returns True when summary exists."""
        summary = SubWorkflowSummary(
            status=WorkflowStatus.COMPLETED,
            output=1,
            total_nodes=1,
            completed_nodes=1,
            failed_nodes=0,
            skipped_nodes=0,
        )

        ctx = WorkflowContext.from_serialized(
            workflow_id='wf-123',
            node_index=1,
            task_name='consumer',
            results_by_node_id={},
            summaries_by_node_id={'sub-node': summary},
        )

        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[int]):
            name = 'child_has_sum'
            definition_key = _definition_key('child_has_sum')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

        node = SubWorkflowNode(workflow_definition=ChildWorkflow, node_id='sub-node')

        assert ctx.has_summary(node) is True

    def test_has_summary_false_missing(self) -> None:
        """has_summary returns False when summary does not exist."""
        ctx = WorkflowContext.from_serialized(
            workflow_id='wf-123',
            node_index=1,
            task_name='consumer',
            results_by_node_id={},
            summaries_by_node_id={},
        )

        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[int]):
            name = 'child_no_sum'
            definition_key = _definition_key('child_no_sum')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

        node = SubWorkflowNode(workflow_definition=ChildWorkflow, node_id='sub-node')

        assert ctx.has_summary(node) is False

    def test_has_summary_false_no_node_id(self) -> None:
        """has_summary returns False when node_id is None."""
        ctx = WorkflowContext.from_serialized(
            workflow_id='wf-123',
            node_index=1,
            task_name='consumer',
            results_by_node_id={},
        )

        fn_a = MockTaskWrapper(task_name='task_a')

        class ChildWorkflow(WorkflowDefinition[int]):
            name = 'child_no_id2'
            definition_key = _definition_key('child_no_id2')
            child = TaskNode(function=fn_a)

            config = WorkflowDefinitionConfig(output=child)

        node = SubWorkflowNode(workflow_definition=ChildWorkflow)

        assert ctx.has_summary(node) is False


# =============================================================================
# SubWorkflowSummary.from_json Tests
# =============================================================================


@pytest.mark.unit
class TestSubWorkflowSummaryFromJson:
    """from_json must fail closed on corrupt persisted data, not coerce to FAILED."""

    def test_valid_status_string_parsed(self) -> None:
        """A recognized status string round-trips into the enum."""
        summary = SubWorkflowSummary.from_json({
            'status': 'COMPLETED',
            'output': 42,
            'total_nodes': 3,
            'completed_nodes': 3,
            'failed_nodes': 0,
            'skipped_nodes': 0,
        })
        assert summary.status == WorkflowStatus.COMPLETED
        assert summary.output == 42
        assert summary.total_nodes == 3

    def test_valid_status_enum_instance_parsed(self) -> None:
        """An already-typed WorkflowStatus value is accepted as-is."""
        summary = SubWorkflowSummary.from_json({
            'status': WorkflowStatus.FAILED,
            'total_nodes': 1,
            'completed_nodes': 0,
            'failed_nodes': 1,
            'skipped_nodes': 0,
        })
        assert summary.status == WorkflowStatus.FAILED

    def test_to_json_from_json_round_trip(self) -> None:
        """to_json emits a bare envelope-free dict that from_json reads back."""
        original = SubWorkflowSummary(
            status=WorkflowStatus.PAUSED,
            output={'k': 'v'},
            total_nodes=2,
            completed_nodes=1,
            failed_nodes=0,
            skipped_nodes=0,
            error_summary='partial',
        )
        payload = original.to_json()
        # Bare dict — no legacy serde class tags.
        assert '__dataclass__' not in payload
        assert payload['status'] == 'PAUSED'

        restored = SubWorkflowSummary.from_json(payload)
        assert restored.status == WorkflowStatus.PAUSED
        assert restored.output == {'k': 'v'}
        assert restored.total_nodes == 2
        assert restored.error_summary == 'partial'

    def test_legacy_dataclass_envelope_no_longer_unwrapped(self) -> None:
        """The legacy __dataclass__ envelope is retired — a wrapper dict now
        fails closed (no top-level status) rather than being unwrapped."""
        with pytest.raises(ValueError):
            SubWorkflowSummary.from_json({
                '__dataclass__': True,
                'module': 'horsies.core.models.workflow.context',
                'qualname': 'SubWorkflowSummary',
                'data': {'status': 'PAUSED', 'total_nodes': 2,
                         'completed_nodes': 1, 'failed_nodes': 0, 'skipped_nodes': 0},
            })

    def test_error_summary_string_preserved(self) -> None:
        """A string error_summary is preserved verbatim."""
        summary = SubWorkflowSummary.from_json({
            'status': 'FAILED', 'total_nodes': 1, 'completed_nodes': 0,
            'failed_nodes': 1, 'skipped_nodes': 0, 'error_summary': 'boom',
        })
        assert summary.error_summary == 'boom'

    def test_error_summary_null_is_none(self) -> None:
        """A missing/null error_summary maps to None."""
        summary = SubWorkflowSummary.from_json({
            'status': 'COMPLETED', 'total_nodes': 1, 'completed_nodes': 1,
            'failed_nodes': 0, 'skipped_nodes': 0,
        })
        assert summary.error_summary is None

    def test_non_string_error_summary_raises(self) -> None:
        """A non-string error_summary is surfaced, not coerced via str()."""
        with pytest.raises(ValueError, match='error_summary must be a string or null'):
            SubWorkflowSummary.from_json({
                'status': 'FAILED', 'total_nodes': 1, 'completed_nodes': 0,
                'failed_nodes': 1, 'skipped_nodes': 0, 'error_summary': {'code': 5},
            })

    def test_missing_count_raises(self) -> None:
        """A missing count is surfaced, not defaulted to 0."""
        with pytest.raises(ValueError, match='total_nodes must be a non-negative integer'):
            SubWorkflowSummary.from_json({
                'status': 'COMPLETED', 'completed_nodes': 0,
                'failed_nodes': 0, 'skipped_nodes': 0,
            })

    def test_non_numeric_count_raises(self) -> None:
        """A non-numeric count is surfaced, not silently coerced to 0."""
        with pytest.raises(ValueError, match='completed_nodes must be a non-negative integer'):
            SubWorkflowSummary.from_json({
                'status': 'COMPLETED', 'total_nodes': 1, 'completed_nodes': 'two',
                'failed_nodes': 0, 'skipped_nodes': 0,
            })

    def test_negative_count_raises(self) -> None:
        """A negative count is rejected."""
        with pytest.raises(ValueError, match='failed_nodes must be a non-negative integer'):
            SubWorkflowSummary.from_json({
                'status': 'COMPLETED', 'total_nodes': 1, 'completed_nodes': 1,
                'failed_nodes': -1, 'skipped_nodes': 0,
            })

    def test_bool_count_raises(self) -> None:
        """A bool count (int subclass) is rejected as not a real count."""
        with pytest.raises(ValueError, match='skipped_nodes must be a non-negative integer'):
            SubWorkflowSummary.from_json({
                'status': 'COMPLETED', 'total_nodes': 1, 'completed_nodes': 1,
                'failed_nodes': 0, 'skipped_nodes': True,
            })

    def test_unrecognized_status_string_raises(self) -> None:
        """An invalid status string is surfaced, not coerced to FAILED."""
        with pytest.raises(ValueError, match='unrecognized status'):
            SubWorkflowSummary.from_json({'status': 'NOT_A_STATUS', 'total_nodes': 1})

    def test_non_string_status_raises(self) -> None:
        """A non-string, non-enum status is surfaced, not coerced to FAILED."""
        with pytest.raises(ValueError, match='status must be a status string'):
            SubWorkflowSummary.from_json({'status': 123})

    def test_missing_status_raises(self) -> None:
        """A missing status is surfaced, not coerced to FAILED."""
        with pytest.raises(ValueError, match='status must be a status string'):
            SubWorkflowSummary.from_json({'total_nodes': 1})

    def test_non_dict_payload_raises(self) -> None:
        """A non-dict payload is rejected with a clear error (not AttributeError)."""
        with pytest.raises(ValueError, match='must be a string-keyed dict'):
            SubWorkflowSummary.from_json([1, 2, 3])


# =============================================================================
# Enum is_terminal Property Tests
# =============================================================================


@pytest.mark.unit
class TestEnumIsTerminal:
    """Tests for is_terminal property on workflow enums."""

    def test_workflow_status_terminal_states(self) -> None:
        """COMPLETED, FAILED, CANCELLED are terminal."""
        assert WorkflowStatus.COMPLETED.is_terminal is True
        assert WorkflowStatus.FAILED.is_terminal is True
        assert WorkflowStatus.CANCELLED.is_terminal is True

    def test_workflow_status_non_terminal_states(self) -> None:
        """PENDING, RUNNING, PAUSED are not terminal."""
        assert WorkflowStatus.PENDING.is_terminal is False
        assert WorkflowStatus.RUNNING.is_terminal is False
        assert WorkflowStatus.PAUSED.is_terminal is False

    def test_workflow_task_status_terminal_states(self) -> None:
        """COMPLETED, FAILED, SKIPPED are terminal."""
        assert WorkflowNodeStatus.COMPLETED.is_terminal is True
        assert WorkflowNodeStatus.FAILED.is_terminal is True
        assert WorkflowNodeStatus.SKIPPED.is_terminal is True

    def test_workflow_task_status_non_terminal_states(self) -> None:
        """PENDING, READY, ENQUEUED, RUNNING are not terminal."""
        assert WorkflowNodeStatus.PENDING.is_terminal is False
        assert WorkflowNodeStatus.READY.is_terminal is False
        assert WorkflowNodeStatus.ENQUEUED.is_terminal is False
        assert WorkflowNodeStatus.RUNNING.is_terminal is False


# =============================================================================
# Node ID Length Validation Test
# =============================================================================


@pytest.mark.unit
class TestNodeIdLengthValidation:
    """Tests for node_id length limit (128 chars)."""

    def test_node_id_exceeds_128_chars_raises(self) -> None:
        """Explicit node_id > 128 characters raises WORKFLOW_INVALID_NODE_ID."""
        fn_a = MockTaskWrapper(task_name='task_a')
        long_id = 'a' * 129
        node_a = TaskNode(function=fn_a, node_id=long_id)

        with pytest.raises(WorkflowValidationError) as exc_info:
            WorkflowSpec(name='long_id', nodes=[node_a])

        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_INVALID_NODE_ID


# =============================================================================
# Task node priority and good_until validation (HRS-034, HRS-035)
# =============================================================================


def _minimal_app() -> Any:
    from pydantic import SecretStr

    from horsies.core.app import Horsies
    from horsies.core.models.app import AppConfig
    from horsies.core.models.broker import PostgresConfig

    return Horsies(
        config=AppConfig(
            database_outage_tolerance=OutageTolerance.none(),
            idempotency_key_horizon=timedelta(days=1),
            database=PostgresConfig(
                database_url=SecretStr('postgresql://test:test@localhost/test'),
            ),
        )
    )


@pytest.mark.unit
class TestTaskNodeOptionValidation:
    """Spec construction refuses a priority outside 1..100 and a naive good_until."""

    @pytest.mark.parametrize('priority', [0, 101, -1])
    def test_priority_outside_the_range_is_refused(self, priority: int) -> None:
        node = TaskNode(function=MockTaskWrapper(task_name='rank'), priority=priority)

        with pytest.raises(WorkflowValidationError) as exc_info:
            WorkflowSpec(name='bad_priority', nodes=[node])

        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_INVALID_PRIORITY
        assert f"node 'rank' sets priority={priority}" in exc_info.value.notes

    @pytest.mark.parametrize('priority', [1, 100, None])
    def test_priority_inside_the_range_or_unset_is_accepted(
        self, priority: int | None,
    ) -> None:
        node = TaskNode(function=MockTaskWrapper(task_name='rank'), priority=priority)

        spec: WorkflowSpec[Any] = WorkflowSpec(name='good_priority', nodes=[node])

        built = spec.nodes[0]
        assert isinstance(built, TaskNode)
        assert built.priority == priority

    def test_naive_good_until_is_refused(self) -> None:
        naive = datetime(2030, 1, 1, 12, 0)
        node = TaskNode(function=MockTaskWrapper(task_name='expire'), good_until=naive)

        with pytest.raises(WorkflowValidationError) as exc_info:
            WorkflowSpec(name='naive_deadline', nodes=[node])

        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_NAIVE_GOOD_UNTIL
        assert "node 'expire'" in exc_info.value.notes[0]

    @pytest.mark.parametrize(
        'good_until',
        [
            datetime(2030, 1, 1, 12, 0, tzinfo=timezone.utc),
            datetime(2030, 1, 1, 12, 0, tzinfo=timezone(timedelta(hours=-5))),
            None,
        ],
        ids=['utc', 'offset', 'unset'],
    )
    def test_aware_or_unset_good_until_is_accepted(
        self, good_until: datetime | None,
    ) -> None:
        node = TaskNode(function=MockTaskWrapper(task_name='expire'), good_until=good_until)

        spec: WorkflowSpec[Any] = WorkflowSpec(name='aware_deadline', nodes=[node])

        built = spec.nodes[0]
        assert isinstance(built, TaskNode)
        assert built.good_until == good_until

    def test_a_node_that_is_not_a_root_is_checked(self) -> None:
        root = TaskNode(function=MockTaskWrapper(task_name='root'))
        child = TaskNode(
            function=MockTaskWrapper(task_name='child'), waits_for=[root], priority=0,
        )

        with pytest.raises(WorkflowValidationError) as exc_info:
            WorkflowSpec(name='child_priority', nodes=[root, child])

        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_INVALID_PRIORITY
        assert "node 'child' sets priority=0" in exc_info.value.notes

    def test_both_rules_on_one_node_are_reported_together(self) -> None:
        node = TaskNode(
            function=MockTaskWrapper(task_name='both'),
            priority=101,
            good_until=datetime(2030, 1, 1),
        )

        with pytest.raises(MultipleValidationErrors) as exc_info:
            WorkflowSpec(name='both_rules', nodes=[node])

        codes = [error.code for error in exc_info.value.report.refusals]
        assert codes == [
            HorsiesErrorCode.WORKFLOW_INVALID_PRIORITY,
            HorsiesErrorCode.WORKFLOW_NAIVE_GOOD_UNTIL,
        ]

    def test_app_workflow_refuses_a_node_priority_outside_the_range(self) -> None:
        fn = MockTaskWrapper(task_name='rank')

        with pytest.raises(WorkflowValidationError) as exc_info:
            _minimal_app().workflow(
                name='app_bad_priority',
                nodes=[fn.node(priority=0)()],
                definition_key=_definition_key('app_bad_priority'),
            )

        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_INVALID_PRIORITY

    def test_definition_build_refuses_a_naive_good_until(self) -> None:
        fn = MockTaskWrapper(task_name='expire')

        class NaiveDeadlineWorkflow(WorkflowDefinition[NoWorkflowOutput]):
            name = 'definition_naive_deadline'
            definition_key = _definition_key('definition_naive_deadline')
            expire = TaskNode(function=fn, good_until=datetime(2030, 1, 1))

        with pytest.raises(WorkflowValidationError) as exc_info:
            NaiveDeadlineWorkflow.build(_minimal_app())

        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_NAIVE_GOOD_UNTIL


# =============================================================================
# Success Policy Optional Task Validation Test
# =============================================================================


@pytest.mark.unit
class TestSuccessPolicyOptionalValidation:
    """Tests for success_policy optional task validation."""

    def test_optional_task_not_in_workflow_raises(self) -> None:
        """success_policy.optional referencing task not in workflow raises HRS-012."""
        fn_a = MockTaskWrapper(task_name='task_a')
        fn_external = MockTaskWrapper(task_name='external')

        node_a = TaskNode(function=fn_a)
        node_external = TaskNode(function=fn_external)

        policy = SuccessPolicy(
            cases=[SuccessCase(required=[node_a])],
            optional=[node_external],  # not in tasks
        )

        with pytest.raises(WorkflowValidationError, match='not in workflow') as exc_info:
            WorkflowSpec(
                name='bad_optional', nodes=[node_a], success_policy=policy,
            )

        assert exc_info.value.code == HorsiesErrorCode.WORKFLOW_INVALID_SUCCESS_POLICY


# =============================================================================
# node_id_from_text Tests
# =============================================================================


@pytest.mark.unit
class TestNodeIdFromText:
    """Tests for node_id_from_text() function and workflow name handling."""

    def test_replaces_spaces_with_underscores(self) -> None:
        assert node_id_from_text('Hello World') == 'Hello_World'
        assert node_id_from_text('My Workflow Name') == 'My_Workflow_Name'

    def test_preserves_valid_characters(self) -> None:
        assert node_id_from_text('task:v2.0') == 'task:v2.0'
        assert node_id_from_text('my-task-name') == 'my-task-name'
        assert node_id_from_text('prefix.suffix') == 'prefix.suffix'

    def test_removes_invalid_characters(self) -> None:
        assert node_id_from_text('Hello!World') == 'HelloWorld'
        assert node_id_from_text('test@#$%chars') == 'testchars'
        assert node_id_from_text('parentheses(removed)') == 'parenthesesremoved'

    def test_handles_mixed_input(self) -> None:
        assert node_id_from_text('My App: v2.0!') == 'My_App:_v2.0'
        assert node_id_from_text('Company Name (Inc.)') == 'Company_Name_Inc.'

    def test_returns_underscore_for_empty_result(self) -> None:
        assert node_id_from_text('!@#$%') == '_'
        assert node_id_from_text('') == '_'

    def test_output_matches_node_id_pattern(self) -> None:
        """The output of node_id_from_text always matches NODE_ID_PATTERN."""
        test_inputs = [
            'Hello World',
            'My Company Name GmbH',
            'task:v2.0',
            'special!@#chars',
            'mixed Input-with_stuff.here',
        ]
        for input_str in test_inputs:
            result = node_id_from_text(input_str)
            assert NODE_ID_PATTERN.match(result) is not None, (
                f'node_id_from_text({input_str!r}) = {result!r} does not match NODE_ID_PATTERN'
            )


# =============================================================================
# NODE_ID_PATTERN Validation Tests
# =============================================================================


@pytest.mark.unit
class TestNodeIdPattern:
    """Tests for NODE_ID_PATTERN regex validation."""

    def test_valid_node_ids(self) -> None:
        valid_ids = [
            'simple',
            'with_underscore',
            'with-hyphen',
            'with:colon',
            'with.dot',
            'MixedCase123',
            'workflow_name:0',
            'my-task.v2:42',
        ]
        for node_id in valid_ids:
            assert NODE_ID_PATTERN.match(node_id) is not None, (
                f'{node_id!r} should be valid'
            )

    def test_invalid_node_ids(self) -> None:
        invalid_ids = [
            'with space',
            'with!exclaim',
            'with@at',
            'with#hash',
            'with$dollar',
            'with%percent',
            '(parentheses)',
            '',
        ]
        for node_id in invalid_ids:
            match = NODE_ID_PATTERN.match(node_id)
            assert match is None, f'{node_id!r} should be invalid'


@pytest.mark.unit
class TestWorkflowPackageExports:
    """The workflow package __all__ must stay in sync with its re-exports."""

    def test_all_names_are_importable(self) -> None:
        import horsies.core.models.workflow as wf

        for name in wf.__all__:
            assert hasattr(wf, name), f'{name!r} in __all__ but not importable'

    def test_explicit_reexports_are_in_all(self) -> None:
        """Names using the `X as X` explicit-re-export idiom must appear in
        __all__ (regression for prior drift: OkT/OkT_co/OutT,
        NODE_ID_PATTERN, WorkflowDefinitionMeta)."""
        import horsies.core.models.workflow as wf

        for name in (
            'OkT',
            'OkT_co',
            'OutT',
            'NODE_ID_PATTERN',
            'WorkflowDefinitionMeta',
        ):
            assert name in wf.__all__, f'{name!r} re-exported but missing from __all__'
            assert hasattr(wf, name)
