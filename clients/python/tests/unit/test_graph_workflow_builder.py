"""Graph workflow builders: registration, build, child nodes, calls, check
cases, the registry by name, and builders that a factory function registers."""

from __future__ import annotations

import types
from collections.abc import Callable
from datetime import timedelta
from typing import Any, cast

import pytest
from pydantic import SecretStr

from horsies import from_node
from horsies.core.app import Horsies
from horsies.core.errors import HorsiesErrorCode, RegistryError, GraphWorkflowValidationError
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.models.outcome import TaskOutcome
from horsies.core.models.tasks import TaskError
from horsies.core.models.workflow import (
    GraphWorkflowBuilder,
    GraphWorkflowCall,
    GraphWorkflowNode,
    GraphWorkflowSpec,
    NoGraphOutput,
)
from horsies.core.models.workflow.build_scope import (
    InBuilder,
    OutsideBuilder,
    current_build_scope,
)
from horsies.core.models.workflow.spec import require_built_by_builder, spec_build_scope
from horsies.core.models.workflow.typing_utils import (
    DeclaredOutput,
    OutputNotDeclared,
    builder_output_declaration,
)
from horsies.core.types.result import Ok, Result
from horsies.core.workflows.child_build import (
    ChildGraphNodeKind,
    NodeOwner,
    _load_builder,  # pyright: ignore[reportPrivateUsage]
    graph_workflow_node_row,
)
from horsies.core.workflows.registry import BuilderFound, BuilderNotRegistered, find_builder
from horsies.core.workflows.spec_data import workflow_spec_data
from horsies._catalog.workflow_spec import SpecDefinitionKeyKeyed, SpecNodeBodySubWorkflow


def _make_app() -> Horsies:
    return Horsies(
        config=AppConfig(
            database_outage_tolerance=OutageTolerance.none(),
            idempotency_key_horizon=timedelta(days=1),
            database=PostgresConfig(
                database_url=SecretStr('postgresql://user:pass@127.0.0.1:1/none'),
            ),
        ),
    )


class _Tasks:
    """A producer task and a consumer task of its outcome, on one app."""

    def __init__(self, app: Horsies) -> None:
        @app.task('produce')
        def produce(*, value: int) -> Result[int, TaskError]:
            return Ok(value)

        @app.task('consume')
        def consume(*, outcome: TaskOutcome[int, TaskError]) -> Result[int, TaskError]:
            return Ok(1)

        self.produce = produce
        self.consume = consume


def _register_pipeline(app: Horsies, name: str = 'pipeline') -> GraphWorkflowBuilder[..., int]:
    """A builder ``name`` with one input whose output is the consumer result."""
    tasks = _Tasks(app)

    @app.graph_workflow_builder(name)
    def pipeline(*, value: int) -> GraphWorkflowSpec[int]:
        first = tasks.produce.node(node_id='produce')(value=value)
        second = tasks.consume.node(node_id='consume')(outcome=from_node(first))
        return app.graph_workflow(nodes=[first, second], output=second)

    return pipeline


# =============================================================================
# Registration
# =============================================================================


class TestRegistration:
    def test_the_decorator_registers_the_builder_under_its_name(self) -> None:
        app = _make_app()
        pipeline = _register_pipeline(app)

        assert isinstance(pipeline, GraphWorkflowBuilder)
        assert pipeline.name == 'pipeline'
        assert app.graph_workflow_builders['pipeline'] is pipeline

    @pytest.mark.parametrize('name', ['', '   '])
    def test_an_empty_name_is_refused(self, name: str) -> None:
        app = _make_app()
        with pytest.raises(GraphWorkflowValidationError) as refusal:

            @app.graph_workflow_builder(name)
            def empty() -> GraphWorkflowSpec[NoGraphOutput]:
                return app.graph_workflow(nodes=[])

        assert refusal.value.code == HorsiesErrorCode.GRAPH_BUILDER_NO_NAME
        assert dict(app.graph_workflow_builders) == {}

    def test_a_positional_parameter_is_refused(self) -> None:
        app = _make_app()
        with pytest.raises(GraphWorkflowValidationError) as refusal:

            @app.graph_workflow_builder('positional')
            def positional(value: int) -> GraphWorkflowSpec[NoGraphOutput]:
                return app.graph_workflow(nodes=[])

        assert refusal.value.code == HorsiesErrorCode.GRAPH_POSITIONAL_INPUT_NOT_SUPPORTED
        assert 'value' in str(refusal.value)

    def test_var_positional_and_var_keyword_parameters_are_refused(self) -> None:
        app = _make_app()
        with pytest.raises(GraphWorkflowValidationError) as refusal:

            @app.graph_workflow_builder('catch_all')
            def catch_all(*args: int, **kwargs: int) -> GraphWorkflowSpec[NoGraphOutput]:
                return app.graph_workflow(nodes=[])

        assert refusal.value.code == HorsiesErrorCode.GRAPH_POSITIONAL_INPUT_NOT_SUPPORTED
        assert "['args', 'kwargs']" in str(refusal.value)

    def test_a_parameter_without_annotation_is_refused(self) -> None:
        app = _make_app()
        with pytest.raises(GraphWorkflowValidationError) as refusal:

            @app.graph_workflow_builder('bare')
            def bare(*, value) -> GraphWorkflowSpec[NoGraphOutput]:  # pyright: ignore[reportMissingParameterType, reportUnknownParameterType]
                return app.graph_workflow(nodes=[])

        assert refusal.value.code == HorsiesErrorCode.GRAPH_INPUT_NOT_SERIALIZABLE
        assert '<no annotation>' in str(refusal.value)

    def test_a_parameter_of_a_banned_type_is_refused(self) -> None:
        app = _make_app()
        with pytest.raises(GraphWorkflowValidationError) as refusal:

            @app.graph_workflow_builder('opaque')
            def opaque(*, value: object) -> GraphWorkflowSpec[NoGraphOutput]:
                return app.graph_workflow(nodes=[])

        assert refusal.value.code == HorsiesErrorCode.GRAPH_INPUT_NOT_SERIALIZABLE
        assert 'object' in str(refusal.value)

    def test_a_signature_that_cannot_be_read_is_refused(self) -> None:
        app = _make_app()

        class Unreadable:
            __signature__ = 'not a signature'

            def __call__(self) -> GraphWorkflowSpec[NoGraphOutput]:
                return app.graph_workflow(nodes=[])

        function = cast(Callable[[], GraphWorkflowSpec[NoGraphOutput]], Unreadable())
        with pytest.raises(GraphWorkflowValidationError) as refusal:
            app.graph_workflow_builder('unreadable')(function)

        assert refusal.value.code == HorsiesErrorCode.GRAPH_BUILDER_EXCEPTION

    def test_a_second_builder_with_a_registered_name_is_refused(self) -> None:
        app = _make_app()
        first = _register_pipeline(app)
        with pytest.raises(RegistryError) as refusal:

            @app.graph_workflow_builder('pipeline')
            def other(*, value: int) -> GraphWorkflowSpec[NoGraphOutput]:
                return app.graph_workflow(nodes=[])

        assert refusal.value.code == HorsiesErrorCode.GRAPH_BUILDER_DUPLICATE_NAME
        assert app.graph_workflow_builders['pipeline'] is first

    def test_a_reimport_of_the_same_definition_gives_the_registered_builder(self) -> None:
        app = _make_app()
        source = (
            'from horsies.core.models.workflow import GraphWorkflowSpec, NoGraphOutput\n'
            '@app.graph_workflow_builder("imported")\n'
            'def imported() -> GraphWorkflowSpec[NoGraphOutput]:\n'
            '    return app.graph_workflow(nodes=[])\n'
        )
        code = compile(source, '/virtual/imported_builders.py', 'exec')
        first_module = types.ModuleType('imported_builders')
        first_module.__dict__['app'] = app
        exec(code, first_module.__dict__)
        second_module = types.ModuleType('imported_builders_again')
        second_module.__dict__['app'] = app
        exec(code, second_module.__dict__)

        assert second_module.__dict__['imported'] is first_module.__dict__['imported']
        assert app.graph_workflow_builders['imported'] is first_module.__dict__['imported']


# =============================================================================
# Factory functions
# =============================================================================


def _register_chain(app: Horsies, name: str, tasks: _Tasks) -> GraphWorkflowBuilder[..., int]:
    """A factory: one builder per call, under ``name``."""

    @app.graph_workflow_builder(name)
    def chain(*, value: int) -> GraphWorkflowSpec[int]:
        head = tasks.produce.node(node_id='head')(value=value)
        tail = tasks.consume.node(node_id='tail')(outcome=from_node(head))
        return app.graph_workflow(nodes=[head, tail], output=tail)

    chain.add_check_case(value=1)
    return chain


class TestFactory:
    def test_a_factory_registers_builders_that_build_and_pass_check(self) -> None:
        app = _make_app()
        tasks = _Tasks(app)
        nightly = _register_chain(app, 'nightly', tasks)
        hourly = _register_chain(app, 'hourly', tasks)

        assert nightly.build(value=1).name == 'nightly'
        assert hourly.build(value=2).name == 'hourly'
        assert set(app.graph_workflow_builders) == {'nightly', 'hourly'}
        assert app.check().refusals == []

    def test_a_factory_that_registers_one_name_twice_is_refused(self) -> None:
        app = _make_app()
        tasks = _Tasks(app)
        _ = _register_chain(app, 'nightly', tasks)
        with pytest.raises(RegistryError) as refusal:
            _ = _register_chain(app, 'nightly', tasks)

        assert refusal.value.code == HorsiesErrorCode.GRAPH_BUILDER_DUPLICATE_NAME


# =============================================================================
# build
# =============================================================================


class TestBuild:
    def test_the_spec_takes_the_registered_name_and_the_scope_of_its_call(self) -> None:
        app = _make_app()
        pipeline = _register_pipeline(app)

        spec = pipeline.build(value=3)

        assert spec.name == 'pipeline'
        match spec_build_scope(spec):
            case InBuilder(builder_name=builder_name):
                assert builder_name == 'pipeline'
            case OutsideBuilder():
                pytest.fail('a built spec records the call of its builder')
        assert current_build_scope() == OutsideBuilder()

    def test_two_builds_have_two_call_scopes(self) -> None:
        app = _make_app()
        pipeline = _register_pipeline(app)

        assert spec_build_scope(pipeline.build(value=1)) != spec_build_scope(pipeline.build(value=1))

    def test_positional_inputs_are_refused(self) -> None:
        app = _make_app()
        pipeline = _register_pipeline(app)

        with pytest.raises(GraphWorkflowValidationError) as refusal:
            pipeline.build(3)

        assert refusal.value.code == HorsiesErrorCode.GRAPH_POSITIONAL_INPUT_NOT_SUPPORTED

    def test_a_return_value_that_is_not_a_spec_is_refused(self) -> None:
        app = _make_app()

        @app.graph_workflow_builder('not_a_spec')
        def not_a_spec() -> GraphWorkflowSpec[NoGraphOutput]:
            return cast(GraphWorkflowSpec[NoGraphOutput], 'spec')

        with pytest.raises(GraphWorkflowValidationError) as refusal:
            not_a_spec.build()

        assert refusal.value.code == HorsiesErrorCode.GRAPH_BUILDER_EXCEPTION
        assert 'str' in str(refusal.value)

    def test_a_spec_that_this_call_did_not_build_is_refused(self) -> None:
        app = _make_app()
        produce = _Tasks(app).produce
        cached: list[GraphWorkflowSpec[NoGraphOutput]] = []

        @app.graph_workflow_builder('cached')
        def cached_graph() -> GraphWorkflowSpec[NoGraphOutput]:
            if not cached:
                cached.append(app.graph_workflow(nodes=[produce.node()(value=1)]))
            return cached[0]

        _ = cached_graph.build()
        with pytest.raises(GraphWorkflowValidationError) as refusal:
            cached_graph.build()

        assert refusal.value.code == HorsiesErrorCode.GRAPH_BUILDER_EXCEPTION
        assert 'did not build' in str(refusal.value)

    def test_an_output_of_another_type_than_declared_is_refused(self) -> None:
        app = _make_app()
        produce = _Tasks(app).produce

        @app.graph_workflow_builder('lying')
        def lying(*, value: int) -> GraphWorkflowSpec[str]:
            node = produce.node()(value=value)
            return cast(GraphWorkflowSpec[str], app.graph_workflow(nodes=[node], output=node))

        with pytest.raises(GraphWorkflowValidationError) as refusal:
            lying.build(value=1)

        assert refusal.value.code == HorsiesErrorCode.GRAPH_OUTPUT_TYPE_MISMATCH

    def test_no_output_needs_the_declared_no_graph_output(self) -> None:
        app = _make_app()
        produce = _Tasks(app).produce

        @app.graph_workflow_builder('declares_int')
        def declares_int() -> GraphWorkflowSpec[int]:
            return cast(GraphWorkflowSpec[int], app.graph_workflow(nodes=[produce.node()(value=1)]))

        @app.graph_workflow_builder('declares_none')
        def declares_none() -> GraphWorkflowSpec[NoGraphOutput]:
            return app.graph_workflow(nodes=[produce.node()(value=1)])

        with pytest.raises(GraphWorkflowValidationError) as refusal:
            declares_int.build()

        assert refusal.value.code == HorsiesErrorCode.GRAPH_OUTPUT_TYPE_MISMATCH
        assert declares_none.build().output is None

    def test_an_exception_of_the_function_propagates_and_the_scope_ends(self) -> None:
        app = _make_app()

        @app.graph_workflow_builder('raising')
        def raising() -> GraphWorkflowSpec[NoGraphOutput]:
            raise RuntimeError('builder broke')

        with pytest.raises(RuntimeError, match='builder broke'):
            raising.build()

        assert current_build_scope() == OutsideBuilder()

    def test_graph_workflow_outside_a_builder_is_refused(self) -> None:
        app = _make_app()

        with pytest.raises(GraphWorkflowValidationError) as refusal:
            app.graph_workflow(nodes=[])

        assert refusal.value.code == HorsiesErrorCode.GRAPH_SPEC_OUTSIDE_BUILDER

    def test_the_start_refuses_a_spec_built_outside_a_builder(self) -> None:
        app = _make_app()
        produce = _Tasks(app).produce
        direct = GraphWorkflowSpec[Any](name='direct', nodes=[produce.node()(value=1)])

        with pytest.raises(GraphWorkflowValidationError) as refusal:
            require_built_by_builder(direct)

        assert refusal.value.code == HorsiesErrorCode.GRAPH_SPEC_OUTSIDE_BUILDER

    def test_the_start_takes_a_spec_built_by_a_builder(self) -> None:
        app = _make_app()
        spec = _register_pipeline(app).build(value=1)

        assert require_built_by_builder(spec).builder_name == 'pipeline'


# =============================================================================
# Output declaration
# =============================================================================


class TestOutputDeclaration:
    def test_a_declared_output_type_is_read(self) -> None:
        app = _make_app()
        pipeline = _register_pipeline(app)

        assert builder_output_declaration(pipeline) == DeclaredOutput(output_type=int)

    def test_a_missing_return_annotation_is_not_declared(self) -> None:
        app = _make_app()

        def unannotated():
            return app.graph_workflow(nodes=[])

        builder = GraphWorkflowBuilder(name='unannotated', function=unannotated)

        match builder_output_declaration(builder):
            case OutputNotDeclared(reason=reason):
                assert 'no return annotation' in reason
            case DeclaredOutput():
                pytest.fail('an unannotated function declares no output type')

    def test_a_return_annotation_that_is_not_a_graph_spec_is_not_declared(self) -> None:
        def other() -> int:
            return 1

        builder = GraphWorkflowBuilder(
            name='other',
            function=cast(Callable[[], GraphWorkflowSpec[int]], other),
        )

        match builder_output_declaration(builder):
            case OutputNotDeclared(reason=reason):
                assert 'is not GraphWorkflowSpec[T]' in reason
            case DeclaredOutput():
                pytest.fail('an int annotation declares no graph output')


# =============================================================================
# node, call, add_check_case
# =============================================================================


class TestNodeCallAndCases:
    def test_node_makes_a_child_node_of_the_builder(self) -> None:
        app = _make_app()
        pipeline = _register_pipeline(app)

        child = pipeline.node(node_id='child', join='any')(value=4)

        assert isinstance(child, GraphWorkflowNode)
        assert child.builder is pipeline
        assert child.builder_name == 'pipeline'
        assert dict(child.kwargs) == {'value': 4}
        assert child.node_id == 'child'
        assert child.join == 'any'

    def test_a_from_node_input_becomes_args_from_and_a_dependency(self) -> None:
        app = _make_app()
        produce = _Tasks(app).produce

        @app.graph_workflow_builder('takes_outcome')
        def takes_outcome(*, outcome: TaskOutcome[int, TaskError]) -> GraphWorkflowSpec[NoGraphOutput]:
            return app.graph_workflow(nodes=[])

        upstream = produce.node(node_id='up')(value=1)
        child = takes_outcome.node(node_id='child')(outcome=from_node(upstream))

        assert child.args_from == {'outcome': upstream}
        assert child.waits_for == [upstream]
        assert dict(child.kwargs) == {}

    def test_an_input_from_node_and_args_from_at_once_is_refused(self) -> None:
        app = _make_app()
        produce = _Tasks(app).produce

        @app.graph_workflow_builder('takes_outcome')
        def takes_outcome(*, outcome: TaskOutcome[int, TaskError]) -> GraphWorkflowSpec[NoGraphOutput]:
            return app.graph_workflow(nodes=[])

        upstream = produce.node(node_id='up')(value=1)
        with pytest.raises(GraphWorkflowValidationError) as refusal:
            takes_outcome.node(args_from={'outcome': upstream})(outcome=from_node(upstream))

        assert refusal.value.code == HorsiesErrorCode.GRAPH_INPUT_ARGS_FROM_OVERLAP

    def test_positional_node_inputs_are_refused(self) -> None:
        app = _make_app()
        pipeline = _register_pipeline(app)

        with pytest.raises(GraphWorkflowValidationError) as refusal:
            pipeline.node()(4)

        assert refusal.value.code == HorsiesErrorCode.GRAPH_POSITIONAL_INPUT_NOT_SUPPORTED

    def test_call_holds_the_builder_and_read_only_inputs(self) -> None:
        app = _make_app()
        pipeline = _register_pipeline(app)

        call = pipeline.call(value=5)

        assert call == GraphWorkflowCall(builder=pipeline, inputs=call.inputs)
        assert dict(call.inputs) == {'value': 5}
        with pytest.raises(TypeError):
            call.inputs['value'] = 6  # pyright: ignore[reportIndexIssue]

    def test_positional_call_inputs_are_refused(self) -> None:
        app = _make_app()
        pipeline = _register_pipeline(app)

        with pytest.raises(GraphWorkflowValidationError) as refusal:
            pipeline.call(5)

        assert refusal.value.code == HorsiesErrorCode.GRAPH_POSITIONAL_INPUT_NOT_SUPPORTED

    def test_check_cases_keep_their_order(self) -> None:
        app = _make_app()
        pipeline = _register_pipeline(app)

        pipeline.add_check_case(value=1)
        pipeline.add_check_case(value=2)

        assert [dict(case) for case in pipeline.check_cases] == [{'value': 1}, {'value': 2}]

    def test_positional_check_case_inputs_are_refused(self) -> None:
        app = _make_app()
        pipeline = _register_pipeline(app)

        with pytest.raises(GraphWorkflowValidationError) as refusal:
            pipeline.add_check_case(1)

        assert refusal.value.code == HorsiesErrorCode.GRAPH_POSITIONAL_INPUT_NOT_SUPPORTED
        assert pipeline.check_cases == ()


# =============================================================================
# check
# =============================================================================


class TestCheck:
    def test_check_builds_each_case(self) -> None:
        app = _make_app()
        produce = _Tasks(app).produce
        built_with: list[int] = []

        @app.graph_workflow_builder('counted')
        def counted(*, value: int) -> GraphWorkflowSpec[NoGraphOutput]:
            built_with.append(value)
            return app.graph_workflow(nodes=[produce.node()(value=value)])

        counted.add_check_case(value=1)
        counted.add_check_case(value=2)

        assert app.check().refusals == []
        assert built_with == [1, 2]

    def test_a_builder_without_required_inputs_builds_once_with_no_case(self) -> None:
        app = _make_app()
        produce = _Tasks(app).produce
        built: list[int] = []

        @app.graph_workflow_builder('defaults')
        def defaults(*, value: int = 7) -> GraphWorkflowSpec[NoGraphOutput]:
            built.append(value)
            return app.graph_workflow(nodes=[produce.node()(value=value)])

        assert app.check().refusals == []
        assert built == [7]

    def test_a_required_input_without_a_case_is_refused(self) -> None:
        app = _make_app()
        _ = _register_pipeline(app)

        codes = [error.code for error in app.check().refusals]

        assert codes == [HorsiesErrorCode.GRAPH_CHECK_CASES_REQUIRED]

    def test_a_case_with_an_unknown_key_is_refused(self) -> None:
        app = _make_app()
        pipeline = _register_pipeline(app)
        pipeline.add_check_case(**{'value': 1, 'extra': 2})

        refusals = app.check().refusals

        assert [error.code for error in refusals] == [HorsiesErrorCode.GRAPH_CHECK_CASE_INVALID]
        assert "unknown: ['extra']" in str(refusals[0])

    def test_a_case_with_a_missing_key_is_refused(self) -> None:
        app = _make_app()
        pipeline = _register_pipeline(app)
        pipeline.add_check_case(**cast(dict[str, int], {}))

        refusals = app.check().refusals

        assert [error.code for error in refusals] == [HorsiesErrorCode.GRAPH_CHECK_CASE_INVALID]
        assert "missing: ['value']" in str(refusals[0])

    def test_a_builder_exception_in_check_is_a_finding(self) -> None:
        app = _make_app()

        @app.graph_workflow_builder('broken')
        def broken() -> GraphWorkflowSpec[NoGraphOutput]:
            raise RuntimeError('builder broke')

        refusals = app.check().refusals

        assert [error.code for error in refusals] == [HorsiesErrorCode.GRAPH_BUILDER_EXCEPTION]
        assert 'builder broke' in str(refusals[0])

    def test_a_spec_refusal_in_check_is_a_finding(self) -> None:
        app = _make_app()

        @app.graph_workflow_builder('empty')
        def empty() -> GraphWorkflowSpec[NoGraphOutput]:
            return app.graph_workflow(nodes=[])

        codes = [error.code for error in app.check().refusals]

        assert codes == [HorsiesErrorCode.GRAPH_NO_NODES]


class TestChildBuilderRegistration:
    """The check refuses a child node whose builder the app does not register
    under its name (HRS-304): the worker builds the child from the builder of
    its app."""

    def test_a_child_builder_that_the_app_registers_passes(self) -> None:
        app = _make_app()
        child = _register_pipeline(app)
        child.add_check_case(value=1)

        @app.graph_workflow_builder('outer')
        def outer() -> GraphWorkflowSpec[NoGraphOutput]:
            return app.graph_workflow(nodes=[child.node(node_id='child')(value=1)])

        assert app.check().refusals == []

    def test_a_child_builder_of_another_app_is_refused(self) -> None:
        app = _make_app()
        child = _register_pipeline(_make_app())

        @app.graph_workflow_builder('outer')
        def outer() -> GraphWorkflowSpec[NoGraphOutput]:
            return app.graph_workflow(nodes=[child.node(node_id='child')(value=1)])

        refusals = app.check().refusals

        assert [error.code for error in refusals] == [
            HorsiesErrorCode.GRAPH_BUILDER_NOT_REGISTERED,
        ]
        assert isinstance(refusals[0], RegistryError)
        assert "names 'pipeline'" in str(refusals[0])

    def test_another_builder_under_the_child_builder_name_is_refused(self) -> None:
        app = _make_app()
        registered = _register_pipeline(app)
        registered.add_check_case(value=1)
        child = _register_pipeline(_make_app())

        @app.graph_workflow_builder('outer')
        def outer() -> GraphWorkflowSpec[NoGraphOutput]:
            return app.graph_workflow(nodes=[child.node(node_id='child')(value=1)])

        refusals = app.check().refusals

        assert [error.code for error in refusals] == [
            HorsiesErrorCode.GRAPH_BUILDER_NOT_REGISTERED,
        ]
        assert "the app registers '" in str(refusals[0])

    def test_a_child_with_inputs_from_results_is_refused_too(self) -> None:
        app = _make_app()
        produce = _Tasks(app).produce
        other = _make_app()
        other_produce = _Tasks(other).produce

        @other.graph_workflow_builder('takes_outcome')
        def takes_outcome(
            *, outcome: TaskOutcome[int, TaskError],
        ) -> GraphWorkflowSpec[NoGraphOutput]:
            return other.graph_workflow(nodes=[other_produce.node()(value=1)])

        @app.graph_workflow_builder('outer')
        def outer() -> GraphWorkflowSpec[NoGraphOutput]:
            head = produce.node(node_id='head')(value=1)
            child = takes_outcome.node(node_id='child')(outcome=from_node(head))
            return app.graph_workflow(nodes=[head, child])

        codes = [error.code for error in app.check().refusals]

        assert codes == [HorsiesErrorCode.GRAPH_BUILDER_NOT_REGISTERED]


# =============================================================================
# The registry by name and the stored child builder name
# =============================================================================


class TestRegistryByName:
    def test_find_builder_finds_a_registered_name(self) -> None:
        app = _make_app()
        pipeline = _register_pipeline(app)

        assert find_builder(app, 'pipeline') == BuilderFound(builder=pipeline)

    def test_find_builder_does_not_find_another_name(self) -> None:
        app = _make_app()
        _ = _register_pipeline(app)

        assert find_builder(app, 'unknown') == BuilderNotRegistered(name='unknown')

    def test_find_builder_does_not_find_a_builder_of_another_app(self) -> None:
        app = _make_app()
        other = _make_app()
        _ = _register_pipeline(other)

        assert find_builder(app, 'pipeline') == BuilderNotRegistered(name='pipeline')

    def test_the_child_build_loads_the_builder_by_its_stored_name(self) -> None:
        app = _make_app()
        pipeline = _register_pipeline(app)

        assert _load_builder(app, 'pipeline') is pipeline
        assert _load_builder(app, 'unknown') is None
        assert _load_builder(app, None) is None

    def test_a_child_node_row_and_the_spec_data_carry_the_builder_names(self) -> None:
        app = _make_app()
        pipeline = _register_pipeline(app)

        @app.graph_workflow_builder('outer')
        def outer() -> GraphWorkflowSpec[NoGraphOutput]:
            return app.graph_workflow(nodes=[pipeline.node(node_id='child')(value=1)])

        spec = outer.build()
        row = graph_workflow_node_row(cast(GraphWorkflowNode[Any], spec.nodes[0]), NodeOwner.START)
        data = workflow_spec_data(spec, [row])

        match row.kind:
            case ChildGraphNodeKind(builder_name=builder_name):
                assert builder_name == 'pipeline'
            case _:
                pytest.fail('a child graph node row has the child graph kind')
        assert data.definition_key == SpecDefinitionKeyKeyed(key='outer')
        match data.nodes[0].body:
            case SpecNodeBodySubWorkflow(definition_key=child_key):
                assert child_key == 'pipeline'
            case _:
                pytest.fail('a child graph node has the child graph body')
