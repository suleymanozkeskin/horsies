"""Unit tests for horsies.core.models.workflow.typing_utils."""

from __future__ import annotations

import inspect
from typing import Any, TypeVar, Union
from types import UnionType
from unittest.mock import MagicMock, patch

import pytest

from horsies.core.errors import HorsiesErrorCode, GraphWorkflowValidationError
from horsies.core.models.outcome import TaskOutcome
from horsies.core.models.tasks import TaskError
from horsies.core.types.result import Result
from horsies.core.models.workflow.no_output import NoGraphOutput
from horsies.core.models.workflow.builder import GraphWorkflowBuilder
from horsies.core.models.workflow.nodes import TaskNode, GraphWorkflowNode
from horsies.core.models.workflow.spec import GraphWorkflowSpec
from horsies.core.models.workflow.typing_utils import (
    _get_inspect_target,
    _task_accepts_graph_context,
    _get_signature,
    _signature_accepts_kwargs,
    _valid_kwarg_names,
    _resolved_type_hints,
    _extract_outcome_ok_type,
    _extract_return_ok_type,
    _normalize_resolved_ok_type,
    _resolve_task_fn_ok_type,
    DeclaredOutput,
    OutputNotDeclared,
    builder_output_declaration,
    builder_output_ok_type,
    _resolve_source_node_ok_type,
    resolve_source_ok_type,
    validate_builder_output_match,
    _format_type_name,
    _is_ok_type_compatible,
)

T = TypeVar("T")


# =============================================================================
# Helpers
# =============================================================================


class _Uninspectable:
    """Callable whose signature cannot be inspected."""

    @property
    def __signature__(self) -> inspect.Signature:
        raise TypeError("no signature")

    def __call__(self) -> None:
        pass  # pragma: no cover


def _plain_fn(x: int, y: str) -> str:
    return f"{x}{y}"  # pragma: no cover


def _fn_with_workflow_ctx(graph_context: Any, x: int) -> None:
    pass  # pragma: no cover


def _fn_no_workflow_ctx(x: int) -> None:
    pass  # pragma: no cover


def _fn_returns_task_result(x: int) -> Result[str, TaskError]:
    ...  # pragma: no cover


def _fn_returns_optional_task_result(
    x: int,
) -> Result[int, TaskError] | None:
    ...  # pragma: no cover


def _fn_no_return_annotation(x: int):
    pass  # pragma: no cover


# =============================================================================
# TestGetInspectTarget
# =============================================================================


@pytest.mark.unit
class TestGetInspectTarget:
    """Tests for _get_inspect_target()."""

    def test_plain_function_returns_itself(self) -> None:
        # Arrange / Act
        result = _get_inspect_target(_plain_fn)

        # Assert
        assert result is _plain_fn

    def test_function_with_callable_original_fn_returns_original(self) -> None:
        # Arrange
        def wrapper() -> None:
            pass  # pragma: no cover

        def original() -> None:
            pass  # pragma: no cover

        wrapper._original_function = original  # type: ignore[attr-defined]

        # Act
        result = _get_inspect_target(wrapper)

        # Assert
        assert result is original

    def test_function_with_non_callable_original_fn_returns_itself(self) -> None:
        # Arrange
        def wrapper() -> None:
            pass  # pragma: no cover

        wrapper._original_function = "not_callable"  # type: ignore[attr-defined]

        # Act
        result = _get_inspect_target(wrapper)

        # Assert
        assert result is wrapper


# =============================================================================
# TestTaskAcceptsWorkflowCtx
# =============================================================================


@pytest.mark.unit
class TestTaskAcceptsWorkflowCtx:
    """Tests for _task_accepts_graph_context()."""

    def test_returns_true_when_param_present(self) -> None:
        result = _task_accepts_graph_context(_fn_with_workflow_ctx)
        assert result is True

    def test_returns_false_when_param_absent(self) -> None:
        result = _task_accepts_graph_context(_fn_no_workflow_ctx)
        assert result is False

    def test_returns_false_for_uninspectable_callable(self) -> None:
        # Arrange
        uninspectable = _Uninspectable()

        # Act
        result = _task_accepts_graph_context(uninspectable)

        # Assert
        assert result is False


# =============================================================================
# TestGetSignature
# =============================================================================


@pytest.mark.unit
class TestGetSignature:
    """Tests for _get_signature()."""

    def test_normal_function_returns_signature(self) -> None:
        sig = _get_signature(_plain_fn)

        assert sig is not None
        assert isinstance(sig, inspect.Signature)
        assert "x" in sig.parameters
        assert "y" in sig.parameters

    def test_uninspectable_callable_returns_none(self) -> None:
        uninspectable = _Uninspectable()

        result = _get_signature(uninspectable)

        assert result is None

    def test_callable_with_original_fn_uses_original(self) -> None:
        # Arrange
        def original(a: int, b: str) -> None:
            pass  # pragma: no cover

        def wrapper(*args: Any, **kwargs: Any) -> None:
            pass  # pragma: no cover

        wrapper._original_function = original  # type: ignore[attr-defined]

        # Act
        sig = _get_signature(wrapper)

        # Assert
        assert sig is not None
        assert "a" in sig.parameters
        assert "b" in sig.parameters


# =============================================================================
# TestSignatureAcceptsKwargs
# =============================================================================


@pytest.mark.unit
class TestSignatureAcceptsKwargs:
    """Tests for _signature_accepts_kwargs()."""

    def test_function_with_kwargs_returns_true(self) -> None:
        def fn(x: int, **kwargs: Any) -> None:
            pass  # pragma: no cover

        sig = inspect.signature(fn)
        assert _signature_accepts_kwargs(sig) is True

    def test_function_without_kwargs_returns_false(self) -> None:
        def fn(x: int, y: str) -> None:
            pass  # pragma: no cover

        sig = inspect.signature(fn)
        assert _signature_accepts_kwargs(sig) is False

    def test_empty_signature_returns_false(self) -> None:
        def fn() -> None:
            pass  # pragma: no cover

        sig = inspect.signature(fn)
        assert _signature_accepts_kwargs(sig) is False


# =============================================================================
# TestValidKwargNames
# =============================================================================


@pytest.mark.unit
class TestValidKwargNames:
    """Tests for _valid_kwarg_names()."""

    def test_positional_or_keyword_params_included(self) -> None:
        def fn(a: int, b: str) -> None:
            pass  # pragma: no cover

        sig = inspect.signature(fn)
        result = _valid_kwarg_names(sig)
        assert result == {"a", "b"}

    def test_keyword_only_params_included(self) -> None:
        def fn(*, a: int, b: str) -> None:
            pass  # pragma: no cover

        sig = inspect.signature(fn)
        result = _valid_kwarg_names(sig)
        assert result == {"a", "b"}

    def test_var_keyword_excluded(self) -> None:
        def fn(a: int, **kwargs: Any) -> None:
            pass  # pragma: no cover

        sig = inspect.signature(fn)
        result = _valid_kwarg_names(sig)
        assert "kwargs" not in result
        assert result == {"a"}

    def test_var_positional_excluded(self) -> None:
        def fn(*args: Any, kw: int) -> None:
            pass  # pragma: no cover

        sig = inspect.signature(fn)
        result = _valid_kwarg_names(sig)
        assert "args" not in result
        assert result == {"kw"}

    def test_exclude_parameter(self) -> None:
        def fn(a: int, b: str, c: float) -> None:
            pass  # pragma: no cover

        sig = inspect.signature(fn)
        result = _valid_kwarg_names(sig, exclude={"a", "c"})
        assert result == {"b"}

    def test_exclude_none_includes_all(self) -> None:
        def fn(a: int, b: str) -> None:
            pass  # pragma: no cover

        sig = inspect.signature(fn)
        result = _valid_kwarg_names(sig, exclude=None)
        assert result == {"a", "b"}

    def test_empty_signature(self) -> None:
        def fn() -> None:
            pass  # pragma: no cover

        sig = inspect.signature(fn)
        result = _valid_kwarg_names(sig)
        assert result == set()


# =============================================================================
# TestResolvedTypeHints
# =============================================================================


@pytest.mark.unit
class TestResolvedTypeHints:
    """Tests for _resolved_type_hints()."""

    def test_normal_function_returns_hints(self) -> None:
        hints = _resolved_type_hints(_plain_fn)

        assert hints["x"] is int
        assert hints["y"] is str
        assert hints["return"] is str

    def test_class_with_call_fallback(self) -> None:
        # Arrange: an instance of a class with __call__. get_type_hints of
        # the instance raises on Python 3.13 and returns {} on Python 3.14.
        class CallableClass:
            def __call__(self, x: int) -> str:
                ...  # pragma: no cover

        instance = CallableClass()

        # Act
        hints = _resolved_type_hints(instance)

        # Assert: the hints of __call__, on every supported Python
        assert hints == {"x": int, "return": str}

    def test_all_targets_fail_returns_empty_dict(self) -> None:
        # Arrange: patch get_type_hints to always raise
        with patch(
            "horsies.core.models.workflow.typing_utils.get_type_hints",
            autospec=True,
            side_effect=Exception("boom"),
        ):
            result = _resolved_type_hints(_plain_fn)

        assert result == {}

    def test_function_with_original_fn_gets_hints_from_original(self) -> None:
        # Arrange
        def original(x: int) -> str:
            ...  # pragma: no cover

        def wrapper(*args: Any, **kwargs: Any) -> Any:
            ...  # pragma: no cover

        wrapper._original_function = original  # type: ignore[attr-defined]

        # Act
        hints = _resolved_type_hints(wrapper)

        # Assert
        assert hints.get("x") is int
        assert hints.get("return") is str


# =============================================================================
# TestExtractOutcomeOkType
# =============================================================================


@pytest.mark.unit
class TestExtractOutcomeOkType:
    """Tests for _extract_outcome_ok_type()."""

    def test_none_annotation_returns_none(self) -> None:
        assert _extract_outcome_ok_type(None) is None

    def test_task_outcome_with_two_args_extracts_ok_type(self) -> None:
        annotation = TaskOutcome[int, TaskError]
        result = _extract_outcome_ok_type(annotation)
        assert result is int

    def test_task_outcome_wrong_arg_count_returns_none(self) -> None:
        # Arrange: manually construct a generic alias with only 1 arg
        # TaskOutcome normally requires 2 args, but we can test the guard
        # by mocking get_args to return a tuple of length != 2
        with patch(
            "horsies.core.models.workflow.typing_utils.get_args",
            autospec=True,
            return_value=(int,),
        ), patch(
            "horsies.core.models.workflow.typing_utils.get_origin",
            autospec=True,
            return_value=TaskOutcome,
        ):
            result = _extract_outcome_ok_type(TaskOutcome)

        assert result is None

    def test_optional_task_outcome_extracts_ok_type(self) -> None:
        # Union[TaskOutcome[int, TaskError], None]
        annotation = Union[TaskOutcome[int, TaskError], None]
        result = _extract_outcome_ok_type(annotation)
        assert result is int

    def test_union_with_none_extracts_ok_type(self) -> None:
        annotation = Union[None, TaskOutcome[str, TaskError]]
        result = _extract_outcome_ok_type(annotation)
        assert result is str

    def test_pipe_syntax_union_extracts_ok_type(self) -> None:
        # Python 3.10+ pipe syntax: TaskOutcome[int, TaskError] | None
        annotation = TaskOutcome[int, TaskError] | None
        result = _extract_outcome_ok_type(annotation)
        assert result is int

    def test_ambiguous_union_returns_none(self) -> None:
        # Two different TaskOutcome extractions → ambiguous
        annotation = Union[TaskOutcome[int, TaskError], TaskOutcome[str, TaskError]]
        result = _extract_outcome_ok_type(annotation)
        assert result is None

    def test_unrelated_type_returns_none(self) -> None:
        assert _extract_outcome_ok_type(int) is None
        assert _extract_outcome_ok_type(str) is None
        assert _extract_outcome_ok_type(list[int]) is None

    def test_result_annotation_is_not_an_outcome_slot(self) -> None:
        # A return annotation `Result[T, E]` is not an args_from slot.
        assert _extract_outcome_ok_type(Result[int, TaskError]) is None


# =============================================================================
# TestExtractReturnOkType
# =============================================================================


@pytest.mark.unit
class TestExtractReturnOkType:
    """Tests for _extract_return_ok_type()."""

    def test_result_annotation_extracts_ok_type(self) -> None:
        assert _extract_return_ok_type(Result[int, TaskError]) is int

    def test_not_a_result_annotation_returns_none(self) -> None:
        assert _extract_return_ok_type(None) is None
        assert _extract_return_ok_type(int) is None
        assert _extract_return_ok_type(TaskOutcome[int, TaskError]) is None
        assert _extract_return_ok_type(Result[int, TaskError] | None) is None


# =============================================================================
# TestNormalizeResolvedOkType
# =============================================================================


@pytest.mark.unit
class TestNormalizeResolvedOkType:
    """Tests for _normalize_resolved_ok_type()."""

    def test_none_returns_none(self) -> None:
        assert _normalize_resolved_ok_type(None) is None

    def test_typevar_returns_none(self) -> None:
        tv = TypeVar("T")
        assert _normalize_resolved_ok_type(tv) is None

    def test_concrete_type_returns_itself(self) -> None:
        assert _normalize_resolved_ok_type(int) is int
        assert _normalize_resolved_ok_type(str) is str


# =============================================================================
# TestResolveTaskFnOkType
# =============================================================================


@pytest.mark.unit
class TestResolveTaskFnOkType:
    """Tests for _resolve_task_fn_ok_type()."""

    def test_explicit_task_ok_type_attr(self) -> None:
        # Arrange
        def fn() -> None:
            pass  # pragma: no cover

        fn.task_ok_type = int  # type: ignore[attr-defined]

        # Act / Assert
        assert _resolve_task_fn_ok_type(fn) is int

    def test_return_annotation_fallback_via_hints(self) -> None:
        # Arrange: function with Result return annotation
        # Act / Assert
        result = _resolve_task_fn_ok_type(_fn_returns_task_result)
        assert result is str

    def test_signature_fallback_when_hints_fail(self) -> None:
        # Arrange: when get_type_hints fails, the code falls back to
        # sig.return_annotation. Because `from __future__ import annotations`
        # makes annotations strings, we need to mock _get_signature to return
        # a signature with the real type object as return_annotation.
        real_annotation = Result[float, TaskError]
        mock_sig = inspect.Signature(
            parameters=[
                inspect.Parameter("x", inspect.Parameter.POSITIONAL_OR_KEYWORD),
            ],
            return_annotation=real_annotation,
        )

        def fn(x: int) -> None:
            ...  # pragma: no cover

        with patch(
            "horsies.core.models.workflow.typing_utils.get_type_hints",
            autospec=True,
            side_effect=Exception("hints failed"),
        ), patch(
            "horsies.core.models.workflow.typing_utils._get_signature",
            autospec=True,
            return_value=mock_sig,
        ):
            result = _resolve_task_fn_ok_type(fn)

        assert result is float

    def test_no_inspectable_signature_returns_none(self) -> None:
        # Arrange
        uninspectable = _Uninspectable()

        # Hints will also fail for uninspectable
        with patch(
            "horsies.core.models.workflow.typing_utils.get_type_hints",
            autospec=True,
            side_effect=Exception("no hints"),
        ):
            result = _resolve_task_fn_ok_type(uninspectable)

        assert result is None

    def test_signature_with_no_return_annotation_returns_none(self) -> None:
        # Arrange: function with no return annotation and no task_ok_type
        result = _resolve_task_fn_ok_type(_fn_no_return_annotation)
        assert result is None

    def test_typevar_task_ok_type_normalized_to_none(self) -> None:
        # Arrange
        def fn() -> None:
            pass  # pragma: no cover

        fn.task_ok_type = TypeVar("T")  # type: ignore[attr-defined]

        # Act / Assert
        assert _resolve_task_fn_ok_type(fn) is None

    def test_nothing_resolvable_returns_none(self) -> None:
        # Arrange: function with no attr, no hints, no sig
        uninspectable = _Uninspectable()

        with patch(
            "horsies.core.models.workflow.typing_utils.get_type_hints",
            autospec=True,
            side_effect=Exception("no hints"),
        ):
            result = _resolve_task_fn_ok_type(uninspectable)

        assert result is None

    def test_explicit_task_ok_type_none_falls_through_to_hints(self) -> None:
        # Arrange: task_ok_type is None (not set to a useful type)
        # so it should fall through to hints
        result = _resolve_task_fn_ok_type(_fn_returns_task_result)
        assert result is str

    def test_signature_return_empty_returns_none(self) -> None:
        # Arrange: signature exists but return_annotation is empty
        # _fn_no_return_annotation has no type hints and signature return is empty
        with patch(
            "horsies.core.models.workflow.typing_utils.get_type_hints",
            autospec=True,
            side_effect=Exception("hints fail"),
        ):
            result = _resolve_task_fn_ok_type(_fn_no_return_annotation)

        assert result is None


# =============================================================================
# TestBuilderOutputOkType
# =============================================================================


def _builder_of(function: Any, name: str = 'test_wf') -> GraphWorkflowBuilder[..., Any]:
    """A builder with no app: registration checks are not run."""
    return GraphWorkflowBuilder(name=name, function=function)


@pytest.mark.unit
class TestBuilderOutputOkType:
    """Tests for builder_output_ok_type() and builder_output_declaration()."""

    def test_declared_output_resolves_ok_type(self) -> None:
        def graph() -> GraphWorkflowSpec[int]:
            raise AssertionError('not built')

        assert builder_output_ok_type(_builder_of(graph)) is int

    def test_no_return_annotation_returns_none(self) -> None:
        def graph():  # type: ignore[no-untyped-def]  # noqa: ANN202
            raise AssertionError('not built')

        builder = _builder_of(graph)

        assert builder_output_ok_type(builder) is None
        assert isinstance(builder_output_declaration(builder), OutputNotDeclared)

    def test_typevar_generic_returns_none(self) -> None:
        OkT = TypeVar("OkT")

        def graph() -> GraphWorkflowSpec[OkT]:  # type: ignore[type-var]
            raise AssertionError('not built')

        assert builder_output_ok_type(_builder_of(graph)) is None

    def test_wrong_arg_count_returns_none(self) -> None:
        def graph() -> GraphWorkflowSpec[int]:
            raise AssertionError('not built')

        with patch(
            "horsies.core.models.workflow.typing_utils.get_args",
            autospec=True,
            return_value=(),  # 0 args, not 1
        ):
            result = builder_output_ok_type(_builder_of(graph))

        assert result is None

    def test_a_return_that_is_not_a_graph_spec_returns_none(self) -> None:
        def graph() -> list[int]:
            raise AssertionError('not built')

        builder = _builder_of(graph)

        assert builder_output_ok_type(builder) is None
        assert isinstance(builder_output_declaration(builder), OutputNotDeclared)

    def test_a_return_name_that_does_not_resolve_returns_none(self) -> None:
        def graph() -> 'NotDefinedHere':  # type: ignore[name-defined]  # noqa: F821
            raise AssertionError('not built')

        assert builder_output_ok_type(_builder_of(graph)) is None

    def test_declaration_carries_the_output_type(self) -> None:
        def graph() -> GraphWorkflowSpec[str]:
            raise AssertionError('not built')

        assert builder_output_declaration(_builder_of(graph)) == DeclaredOutput(
            output_type=str,
        )


# =============================================================================
# TestResolveSourceNodeOkType
# =============================================================================


@pytest.mark.unit
class TestResolveSourceNodeOkType:
    """Tests for _resolve_source_node_ok_type()."""

    def test_task_node_delegates_to_resolve_task_fn(self) -> None:
        # Arrange
        def fn() -> Result[int, TaskError]:
            ...  # pragma: no cover

        fn.task_ok_type = int  # type: ignore[attr-defined]

        mock_fn = MagicMock()
        mock_fn.task_ok_type = int

        node = MagicMock(spec=TaskNode)
        node.function = mock_fn

        # Act
        with patch(
            "horsies.core.models.workflow.typing_utils._resolve_task_fn_ok_type",
            autospec=True,
            return_value=int,
        ) as mock_resolve:
            result = _resolve_source_node_ok_type(node)

        # Assert
        mock_resolve.assert_called_once_with(mock_fn)
        assert result is int

    def test_graph_workflow_node_delegates_to_builder_output_ok_type(self) -> None:
        # Arrange
        mock_builder = MagicMock()
        node = MagicMock(spec=GraphWorkflowNode)
        node.builder = mock_builder

        # Act
        with patch(
            "horsies.core.models.workflow.typing_utils.builder_output_ok_type",
            autospec=True,
            return_value=str,
        ) as mock_resolve:
            result = _resolve_source_node_ok_type(node)

        # Assert
        mock_resolve.assert_called_once_with(mock_builder)
        assert result is str


# =============================================================================
# TestValidateBuilderOutputMatch
# =============================================================================


@pytest.mark.unit
class TestValidateBuilderOutputMatch:
    """Tests for validate_builder_output_match()."""

    def test_no_output_and_no_generic_is_refused(self) -> None:
        # Arrange: no generic parameter means the declared type is unresolvable.
        mock_builder = MagicMock()
        mock_builder.name = "test_wf"
        mock_spec = MagicMock()
        mock_spec.output = None

        with patch(
            "horsies.core.models.workflow.typing_utils.builder_output_declaration",
            autospec=True,
            return_value=OutputNotDeclared(reason="no return annotation"),
        ):
            with pytest.raises(GraphWorkflowValidationError) as exc:
                validate_builder_output_match(mock_builder, mock_spec)

        assert exc.value.code == HorsiesErrorCode.GRAPH_OUTPUT_TYPE_MISMATCH

    def test_outputless_no_workflow_output_declared_type_no_error(self) -> None:
        mock_builder = MagicMock()
        mock_builder.name = "test_wf"
        mock_spec = MagicMock()
        mock_spec.output = None

        with patch(
            "horsies.core.models.workflow.typing_utils.builder_output_declaration",
            autospec=True,
            return_value=DeclaredOutput(output_type=NoGraphOutput),
        ):
            validate_builder_output_match(mock_builder, mock_spec)

    def test_outputless_none_declared_type_is_refused(self) -> None:
        mock_builder = MagicMock()
        mock_builder.name = "test_wf"
        mock_spec = MagicMock()
        mock_spec.output = None

        with patch(
            "horsies.core.models.workflow.typing_utils.builder_output_declaration",
            autospec=True,
            return_value=DeclaredOutput(output_type=type(None)),
        ):
            with pytest.raises(GraphWorkflowValidationError) as exc:
                validate_builder_output_match(mock_builder, mock_spec)

        assert exc.value.code == HorsiesErrorCode.GRAPH_OUTPUT_TYPE_MISMATCH

    def test_outputless_any_declared_type_is_refused(self) -> None:
        mock_builder = MagicMock()
        mock_builder.name = "test_wf"
        mock_spec = MagicMock()
        mock_spec.output = None

        with patch(
            "horsies.core.models.workflow.typing_utils.builder_output_declaration",
            autospec=True,
            return_value=DeclaredOutput(output_type=Any),
        ):
            with pytest.raises(GraphWorkflowValidationError) as exc:
                validate_builder_output_match(mock_builder, mock_spec)

        assert exc.value.code == HorsiesErrorCode.GRAPH_OUTPUT_TYPE_MISMATCH

    def test_outputless_concrete_declared_type_raises_e025(self) -> None:
        mock_builder = MagicMock()
        mock_builder.name = "test_wf"
        mock_spec = MagicMock()
        mock_spec.output = None
        mock_spec.name = "outputless_bad_contract"

        with patch(
            "horsies.core.models.workflow.typing_utils.builder_output_declaration",
            autospec=True,
            return_value=DeclaredOutput(output_type=int),
        ):
            with pytest.raises(GraphWorkflowValidationError) as exc_info:
                validate_builder_output_match(mock_builder, mock_spec)

        assert exc_info.value.code == HorsiesErrorCode.GRAPH_OUTPUT_TYPE_MISMATCH
        assert "has no output" in exc_info.value.message
        assert "GraphWorkflowSpec[int]" in exc_info.value.message

    def test_unresolvable_declared_type_skips_validation(self) -> None:
        # Arrange
        mock_builder = MagicMock()
        mock_builder.name = "test_wf"
        mock_spec = MagicMock()
        mock_spec.output = MagicMock(spec=TaskNode)

        with patch(
            "horsies.core.models.workflow.typing_utils.builder_output_declaration",
            autospec=True,
            return_value=OutputNotDeclared(reason="no return annotation"),
        ):
            # Act / Assert — should not raise
            validate_builder_output_match(mock_builder, mock_spec)

    def test_declared_any_skips_validation(self) -> None:
        # Arrange
        mock_builder = MagicMock()
        mock_builder.name = "test_wf"
        mock_spec = MagicMock()
        mock_spec.output = MagicMock(spec=TaskNode)

        with patch(
            "horsies.core.models.workflow.typing_utils.builder_output_declaration",
            autospec=True,
            return_value=DeclaredOutput(output_type=Any),
        ):
            validate_builder_output_match(mock_builder, mock_spec)

    def test_actual_unresolvable_skips_validation(self) -> None:
        # Arrange
        mock_builder = MagicMock()
        mock_builder.name = "test_wf"
        mock_spec = MagicMock()
        mock_spec.output = MagicMock(spec=TaskNode)
        mock_spec.name = "test_wf"

        with patch(
            "horsies.core.models.workflow.typing_utils.builder_output_declaration",
            autospec=True,
            return_value=DeclaredOutput(output_type=int),
        ), patch(
            "horsies.core.models.workflow.typing_utils._resolve_source_node_ok_type",
            autospec=True,
            return_value=None,
        ):
            validate_builder_output_match(mock_builder, mock_spec)

    def test_actual_any_skips_validation(self) -> None:
        # Arrange
        mock_builder = MagicMock()
        mock_builder.name = "test_wf"
        mock_spec = MagicMock()
        mock_spec.output = MagicMock(spec=TaskNode)
        mock_spec.name = "test_wf"

        with patch(
            "horsies.core.models.workflow.typing_utils.builder_output_declaration",
            autospec=True,
            return_value=DeclaredOutput(output_type=int),
        ), patch(
            "horsies.core.models.workflow.typing_utils._resolve_source_node_ok_type",
            autospec=True,
            return_value=Any,
        ):
            validate_builder_output_match(mock_builder, mock_spec)

    def test_mismatch_raises_e025(self) -> None:
        # Arrange
        mock_builder = MagicMock()
        mock_builder.name = "test_wf"
        mock_spec = MagicMock()
        mock_spec.output = MagicMock(spec=TaskNode)
        mock_spec.name = "my_workflow"

        with patch(
            "horsies.core.models.workflow.typing_utils.builder_output_declaration",
            autospec=True,
            return_value=DeclaredOutput(output_type=int),
        ), patch(
            "horsies.core.models.workflow.typing_utils._resolve_source_node_ok_type",
            autospec=True,
            return_value=str,
        ):
            with pytest.raises(GraphWorkflowValidationError) as exc_info:
                validate_builder_output_match(mock_builder, mock_spec)

        assert exc_info.value.code == HorsiesErrorCode.GRAPH_OUTPUT_TYPE_MISMATCH

    def test_compatible_types_no_error(self) -> None:
        # Arrange
        mock_builder = MagicMock()
        mock_builder.name = "test_wf"
        mock_spec = MagicMock()
        mock_spec.output = MagicMock(spec=TaskNode)
        mock_spec.name = "test_wf"

        with patch(
            "horsies.core.models.workflow.typing_utils.builder_output_declaration",
            autospec=True,
            return_value=DeclaredOutput(output_type=int),
        ), patch(
            "horsies.core.models.workflow.typing_utils._resolve_source_node_ok_type",
            autospec=True,
            return_value=int,
        ):
            # Act / Assert — should not raise
            validate_builder_output_match(mock_builder, mock_spec)

    def test_mismatch_error_contains_type_names(self) -> None:
        # Arrange
        mock_builder = MagicMock()
        mock_builder.name = "bad_workflow"
        mock_spec = MagicMock()
        mock_spec.output = MagicMock(spec=TaskNode)
        mock_spec.name = "bad_workflow"

        with patch(
            "horsies.core.models.workflow.typing_utils.builder_output_declaration",
            autospec=True,
            return_value=DeclaredOutput(output_type=int),
        ), patch(
            "horsies.core.models.workflow.typing_utils._resolve_source_node_ok_type",
            autospec=True,
            return_value=str,
        ):
            with pytest.raises(GraphWorkflowValidationError) as exc_info:
                validate_builder_output_match(mock_builder, mock_spec)

        error = exc_info.value
        assert "int" in error.message
        assert "str" in error.message
        assert "bad_workflow" in error.message


# =============================================================================
# TestFormatTypeName
# =============================================================================


@pytest.mark.unit
class TestFormatTypeName:
    """Tests for _format_type_name()."""

    def test_none_returns_unknown(self) -> None:
        assert _format_type_name(None) == "unknown"

    def test_any_returns_any(self) -> None:
        assert _format_type_name(Any) == "Any"

    def test_int_returns_int(self) -> None:
        assert _format_type_name(int) == "int"

    def test_custom_class_returns_qualname(self) -> None:
        class MyCustomClass:
            pass

        result = _format_type_name(MyCustomClass)
        assert "MyCustomClass" in result

    def test_generic_alias_returns_repr(self) -> None:
        annotation = list[int]
        result = _format_type_name(annotation)
        assert "list" in result
        assert "int" in result


# =============================================================================
# TestIsOkTypeCompatible
# =============================================================================


@pytest.mark.unit
class TestIsOkTypeCompatible:
    """Tests for _is_ok_type_compatible()."""

    def test_source_any_always_true(self) -> None:
        assert _is_ok_type_compatible(Any, int) is True
        assert _is_ok_type_compatible(Any, str) is True

    def test_expected_any_always_true(self) -> None:
        assert _is_ok_type_compatible(int, Any) is True
        assert _is_ok_type_compatible(str, Any) is True

    def test_exact_match(self) -> None:
        assert _is_ok_type_compatible(int, int) is True
        assert _is_ok_type_compatible(str, str) is True

    def test_subclass_compatible(self) -> None:
        class Number(int):
            pass

        assert _is_ok_type_compatible(Number, int) is True

    def test_bool_is_not_compatible_with_int(self) -> None:
        assert _is_ok_type_compatible(bool, int) is False

    def test_not_subclass_incompatible(self) -> None:
        assert _is_ok_type_compatible(str, int) is False

    def test_expected_union_match(self) -> None:
        expected = Union[int, str]
        assert _is_ok_type_compatible(int, expected) is True
        assert _is_ok_type_compatible(str, expected) is True

    def test_expected_union_no_match(self) -> None:
        expected = Union[int, str]
        assert _is_ok_type_compatible(float, expected) is False

    def test_source_union_all_match(self) -> None:
        class Number(int):
            pass

        source = Union[int, Number]
        assert _is_ok_type_compatible(source, int) is True

    def test_source_union_with_bool_is_false(self) -> None:
        source = Union[int, bool]
        assert _is_ok_type_compatible(source, int) is False

    def test_source_union_partial_match_is_false(self) -> None:
        source = Union[int, str]
        assert _is_ok_type_compatible(source, int) is False

    def test_issubclass_raises_type_error_returns_false(self) -> None:
        # Arrange: types where issubclass raises TypeError
        # Use generic aliases that are types but issubclass fails
        class BadMeta(type):
            def __subclasscheck__(cls, subclass: type) -> bool:
                raise TypeError("bad subclass check")

        class BadType(metaclass=BadMeta):
            pass

        # Act / Assert
        assert _is_ok_type_compatible(BadType, BadType) is True  # exact match first
        # For non-exact match where issubclass would be called:
        class AnotherBadType(metaclass=BadMeta):
            pass

        assert _is_ok_type_compatible(AnotherBadType, BadType) is False

    def test_non_type_non_union_mismatch(self) -> None:
        # Non-type, non-union values that don't match
        assert _is_ok_type_compatible(list[int], list[str]) is False

    def test_pipe_syntax_union_expected(self) -> None:
        expected = int | str
        assert _is_ok_type_compatible(int, expected) is True
        assert _is_ok_type_compatible(float, expected) is False

    def test_pipe_syntax_union_source(self) -> None:
        source = int | bool
        assert _is_ok_type_compatible(source, int) is False

    def test_both_any(self) -> None:
        assert _is_ok_type_compatible(Any, Any) is True


@pytest.mark.unit
class TestResolveSourceOkType:
    """Resolve OkT for a persisted source, unambiguously.

    The caller supplies the source kind:
    - ``child_builder_name`` given: GraphWorkflowNode source, resolved via
      the builder that the app registers under that name.
    - ``child_builder_name`` is ``None``: TaskNode source, resolved via
      the task registry.

    A builder name is never looked up as a task name, and a task name is never
    looked up as a builder name.
    """

    @staticmethod
    def _app_with(
        *,
        tasks: dict[str, Any],
        builders: dict[str, GraphWorkflowBuilder[..., Any]],
    ) -> Any:
        fake_app = MagicMock()
        fake_app.tasks = tasks
        fake_app.graph_workflow_builders = builders
        return fake_app

    @staticmethod
    def _builder_returning(output_type: Any, name: str) -> GraphWorkflowBuilder[..., Any]:
        def graph() -> Any:
            raise AssertionError('not built')

        graph.__annotations__ = {'return': GraphWorkflowSpec[output_type]}
        return GraphWorkflowBuilder(name=name, function=graph)

    def test_resolves_via_task_registry(self) -> None:
        """TaskNode source (no child_builder_name): name in ``app.tasks``."""
        fake_task = MagicMock()
        fake_task.task_ok_type = int
        fake_app = self._app_with(tasks={'my_task': fake_task}, builders={})

        assert resolve_source_ok_type(fake_app, 'my_task') is int

    def test_resolves_child_graph_via_builder_name(self) -> None:
        """GraphWorkflowNode source: resolve by the registered builder name."""
        builder = self._builder_returning(str, 'my_child_workflow')
        fake_app = self._app_with(
            tasks={}, builders={'my_child_workflow': builder},
        )

        # task_name is ignored on the child graph path.
        assert resolve_source_ok_type(
            fake_app, 'irrelevant', child_builder_name='my_child_workflow',
        ) is str

    def test_builder_name_wins_over_colliding_task_name(self) -> None:
        """A task named the same as the builder does NOT hijack the OkT
        resolution of a GraphWorkflowNode source.

        With ``child_builder_name`` the child graph resolves by the builder
        registry, ignoring the colliding task entirely.
        """
        builder = self._builder_returning(str, 'shared_name')
        colliding_task = MagicMock()
        colliding_task.task_ok_type = int
        fake_app = self._app_with(
            tasks={'shared_name': colliding_task},
            builders={'shared_name': builder},
        )

        assert resolve_source_ok_type(
            fake_app, 'shared_name', child_builder_name='shared_name',
        ) is str

        # And the TaskNode source path (no builder name) still resolves the task.
        assert resolve_source_ok_type(fake_app, 'shared_name') is int

    def test_returns_none_when_task_not_registered(self) -> None:
        fake_app = self._app_with(tasks={}, builders={})

        assert resolve_source_ok_type(fake_app, 'unknown_task') is None

    def test_returns_none_when_builder_not_registered(self) -> None:
        """An unknown builder name resolves to None (no task fallback)."""
        fake_task = MagicMock()
        fake_task.task_ok_type = int
        fake_app = self._app_with(tasks={'anything': fake_task}, builders={})

        assert resolve_source_ok_type(
            fake_app, 'anything', child_builder_name='anything',
        ) is None

    def test_returns_none_when_app_none_and_task_source(self) -> None:
        """TaskNode source needs app; without it, None."""
        assert resolve_source_ok_type(None, 'some_task') is None

    def test_returns_none_when_app_none_and_child_graph_source(self) -> None:
        """A child graph source needs the app that registers the builder."""
        assert resolve_source_ok_type(
            None, 'anything', child_builder_name='some_builder',
        ) is None

    def test_builder_name_not_used_as_fallback(self) -> None:
        """A registered builder is NOT found by its name without
        ``child_builder_name``: the task path looks only in the task registry."""
        builder = self._builder_returning(float, 'name_only_workflow')
        fake_app = self._app_with(
            tasks={}, builders={'name_only_workflow': builder},
        )

        assert resolve_source_ok_type(fake_app, 'name_only_workflow') is None
