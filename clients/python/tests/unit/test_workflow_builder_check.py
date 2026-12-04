"""Unit tests for the check phase of graph workflow builders."""

from __future__ import annotations

from datetime import timedelta

import logging
from typing import Annotated, Any
from unittest import mock

import pytest
from pydantic import AfterValidator

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.app import Horsies
from horsies.core.errors import (
    ConfigurationError,
    HorsiesErrorCode,
    WorkflowValidationError,
)
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.queues import CustomQueueConfig, QueueMode
from horsies.core.models.outcome import TaskOutcome
from horsies.core.models.tasks import TaskError
from horsies.core.models.workflow import (
    NoGraphOutput,
    TaskNode,
    GraphWorkflowSpec,
)
from horsies.core.task_decorator import TaskFunction, from_node
from horsies.core.types.result import Ok, Result

pytestmark = pytest.mark.unit


def _make_app() -> Horsies:
    return Horsies(
        config=AppConfig(
            database_outage_tolerance=OutageTolerance.none(),
            idempotency_key_horizon=timedelta(days=1),
            database=PostgresConfig(
                database_url='postgresql://user:pass@localhost/db',
            ),
        ),
    )


def _register_leaf(app: Horsies) -> TaskFunction[[], int]:
    """A real task on ``app``, for the nodes of a builder graph."""

    @app.task('check_leaf')
    def leaf() -> Result[int, TaskError]:
        return Ok(1)

    return leaf


# =============================================================================
# Registration Tests
# =============================================================================


class TestGraphWorkflowBuilderRegistration:
    """Tests for @app.graph_workflow_builder() registration and check cases."""

    def test_decorator_registers_builder(self) -> None:
        """Decorated function is stored in the builder registry by name."""
        app = _make_app()

        @app.graph_workflow_builder('my_builder')
        def my_builder() -> GraphWorkflowSpec[NoGraphOutput]:
            raise NotImplementedError  # pragma: no cover

        builders = app.graph_workflow_builders
        assert len(builders) == 1
        assert builders['my_builder'] is my_builder
        assert my_builder.name == 'my_builder'

    def test_decorator_preserves_function(self) -> None:
        """The builder keeps the original function unchanged."""
        app = _make_app()

        def my_builder() -> GraphWorkflowSpec[NoGraphOutput]:
            raise NotImplementedError  # pragma: no cover

        builder = app.graph_workflow_builder('my_builder')(my_builder)
        assert builder.function is my_builder

    def test_decorator_stores_cases(self) -> None:
        """Cases added to the builder are stored in order."""
        app = _make_app()

        @app.graph_workflow_builder('my_builder')
        def my_builder(*, x: int) -> GraphWorkflowSpec[NoGraphOutput]:
            raise NotImplementedError  # pragma: no cover

        my_builder.add_check_case(x=1)
        my_builder.add_check_case(x=2)

        assert [dict(case) for case in my_builder.check_cases] == [{'x': 1}, {'x': 2}]

    def test_decorator_stores_source_location(self) -> None:
        """A finding of the builder carries the source location of its function."""
        app = _make_app()

        @app.graph_workflow_builder('my_builder')
        def my_builder(*, x: int) -> GraphWorkflowSpec[NoGraphOutput]:
            raise NotImplementedError  # pragma: no cover

        errors = app._check_graph_workflow_builders()
        assert len(errors) == 1
        loc = errors[0].location
        assert loc is not None
        assert loc.file.endswith('test_workflow_builder_check.py')

    def test_multiple_builders_registered(self) -> None:
        """Multiple decorated builders accumulate in the registry."""
        app = _make_app()

        @app.graph_workflow_builder('builder_a')
        def builder_a() -> GraphWorkflowSpec[NoGraphOutput]:
            raise NotImplementedError  # pragma: no cover

        @app.graph_workflow_builder('builder_b')
        def builder_b() -> GraphWorkflowSpec[NoGraphOutput]:
            raise NotImplementedError  # pragma: no cover

        assert len(app.graph_workflow_builders) == 2

    def test_unintrospectable_builder_is_refused_at_registration(self) -> None:
        """Regression: a function whose signature inspect cannot read is
        refused with HRS-029 at registration, not left to crash the check
        phase (check-phase containment contract)."""
        app = _make_app()

        def my_builder() -> GraphWorkflowSpec[NoGraphOutput]:
            raise NotImplementedError  # pragma: no cover

        with mock.patch(
            'horsies.core.app.inspect.signature',
            side_effect=ValueError('no signature found'),
        ):
            with pytest.raises(WorkflowValidationError) as refused:
                app.graph_workflow_builder('my_builder')(my_builder)

        assert refused.value.code == HorsiesErrorCode.WORKFLOW_CHECK_BUILDER_EXCEPTION
        assert 'signature cannot be read' in refused.value.message


# =============================================================================
# _check_graph_workflow_builders Tests
# =============================================================================


class TestCheckGraphWorkflowBuilders:
    """Tests for _check_graph_workflow_builders phase."""

    def test_zero_arg_builder_auto_invoked(self) -> None:
        """Builder with no params is auto-invoked once."""
        app = _make_app()
        leaf = _register_leaf(app)
        call_count = 0

        @app.graph_workflow_builder('my_builder')
        def my_builder() -> GraphWorkflowSpec[NoGraphOutput]:
            nonlocal call_count
            call_count += 1
            return app.graph_workflow(nodes=[TaskNode(function=leaf)])

        errors = app._check_graph_workflow_builders()
        assert errors == []
        assert call_count == 1

    def test_all_defaults_builder_auto_invoked(self) -> None:
        """Builder where all params have defaults is auto-invoked once."""
        app = _make_app()
        leaf = _register_leaf(app)
        call_count = 0

        @app.graph_workflow_builder('my_builder')
        def my_builder(*, x: int = 5) -> GraphWorkflowSpec[NoGraphOutput]:
            nonlocal call_count
            call_count += 1
            return app.graph_workflow(nodes=[TaskNode(function=leaf)])

        errors = app._check_graph_workflow_builders()
        assert errors == []
        assert call_count == 1

    def test_zero_arg_builder_exception_wrapped_as_e029(self) -> None:
        """Unexpected exception from builder is wrapped with HRS-029."""
        app = _make_app()

        @app.graph_workflow_builder('bad_builder')
        def bad_builder() -> GraphWorkflowSpec[NoGraphOutput]:
            raise RuntimeError('kaboom')

        errors = app._check_graph_workflow_builders()
        assert len(errors) == 1
        assert errors[0].code == HorsiesErrorCode.WORKFLOW_CHECK_BUILDER_EXCEPTION
        assert 'kaboom' in str(errors[0])

    def test_builder_returning_non_workflow_spec_wrapped_as_e029(self) -> None:
        """Builder returning non-GraphWorkflowSpec is reported as HRS-029."""
        app = _make_app()

        @app.graph_workflow_builder('bad_builder')
        def bad_builder() -> GraphWorkflowSpec[NoGraphOutput]:
            return None  # type: ignore[return-value]

        errors = app._check_graph_workflow_builders()
        assert len(errors) == 1
        assert errors[0].code == HorsiesErrorCode.WORKFLOW_CHECK_BUILDER_EXCEPTION
        assert 'returned NoneType, not a GraphWorkflowSpec' in str(errors[0])

    def test_builder_validation_error_collected(self) -> None:
        """WorkflowValidationError from builder is collected directly."""
        app = _make_app()

        @app.graph_workflow_builder('bad_workflow_builder')
        def bad_workflow_builder() -> GraphWorkflowSpec[NoGraphOutput]:
            raise WorkflowValidationError(
                message='bad graph',
                code=HorsiesErrorCode.WORKFLOW_CYCLE_DETECTED,
            )

        errors = app._check_graph_workflow_builders()
        assert len(errors) == 1
        assert errors[0].code == HorsiesErrorCode.WORKFLOW_CYCLE_DETECTED

    def test_parameterized_builder_without_cases_e027(self) -> None:
        """Parameterized builder without a check case fails with HRS-027."""
        app = _make_app()

        @app.graph_workflow_builder('my_builder')
        def my_builder(*, urls: list[str]) -> GraphWorkflowSpec[NoGraphOutput]:
            raise NotImplementedError  # pragma: no cover

        errors = app._check_graph_workflow_builders()
        assert len(errors) == 1
        assert errors[0].code == HorsiesErrorCode.WORKFLOW_CHECK_CASES_REQUIRED
        assert 'urls' in str(errors[0])

    def test_parameterized_builder_with_valid_cases(self) -> None:
        """Each case is invoked when cases are valid."""
        app = _make_app()
        leaf = _register_leaf(app)
        invocations: list[dict[str, Any]] = []

        @app.graph_workflow_builder('my_builder')
        def my_builder(*, x: int) -> GraphWorkflowSpec[NoGraphOutput]:
            invocations.append({'x': x})
            return app.graph_workflow(nodes=[TaskNode(function=leaf)])

        my_builder.add_check_case(x=1)
        my_builder.add_check_case(x=2)

        errors = app._check_graph_workflow_builders()
        assert errors == []
        assert invocations == [{'x': 1}, {'x': 2}]

    def test_case_with_unknown_keys_e028(self) -> None:
        """Case with keys not in builder signature fails with HRS-028."""
        app = _make_app()

        @app.graph_workflow_builder('my_builder')
        def my_builder(*, x: int) -> GraphWorkflowSpec[NoGraphOutput]:
            raise NotImplementedError  # pragma: no cover

        my_builder.add_check_case(x=1, bogus=2)  # pyright: ignore[reportCallIssue]

        errors = app._check_graph_workflow_builders()
        assert len(errors) == 1
        assert errors[0].code == HorsiesErrorCode.WORKFLOW_CHECK_CASE_INVALID
        assert 'bogus' in str(errors[0])

    def test_case_missing_required_keys_e028(self) -> None:
        """Case missing required keys fails with HRS-028."""
        app = _make_app()

        @app.graph_workflow_builder('my_builder')
        def my_builder(*, x: int, y: str) -> GraphWorkflowSpec[NoGraphOutput]:
            raise NotImplementedError  # pragma: no cover

        my_builder.add_check_case(x=1)  # pyright: ignore[reportCallIssue]

        errors = app._check_graph_workflow_builders()
        assert len(errors) == 1
        assert errors[0].code == HorsiesErrorCode.WORKFLOW_CHECK_CASE_INVALID
        assert 'y' in str(errors[0])

    def test_case_exception_wrapped_as_e029(self) -> None:
        """Exception during case execution is wrapped with HRS-029."""
        app = _make_app()

        @app.graph_workflow_builder('my_builder')
        def my_builder(*, x: int) -> GraphWorkflowSpec[NoGraphOutput]:
            raise ValueError(f'bad value: {x}')

        my_builder.add_check_case(x=1)

        errors = app._check_graph_workflow_builders()
        assert len(errors) == 1
        assert errors[0].code == HorsiesErrorCode.WORKFLOW_CHECK_BUILDER_EXCEPTION
        assert 'bad value: 1' in str(errors[0])

    def test_send_suppression_active_during_builder_execution(self) -> None:
        """Sends are suppressed while builders execute."""
        app = _make_app()
        leaf = _register_leaf(app)
        suppressed_during_call = False

        @app.graph_workflow_builder('my_builder')
        def my_builder() -> GraphWorkflowSpec[NoGraphOutput]:
            nonlocal suppressed_during_call
            suppressed_during_call = app.are_sends_suppressed()
            return app.graph_workflow(nodes=[TaskNode(function=leaf)])

        # Ensure sends are NOT suppressed before
        assert not app.are_sends_suppressed()
        app._check_graph_workflow_builders()
        assert suppressed_during_call is True
        # Ensure sends are NOT suppressed after
        assert not app.are_sends_suppressed()

    def test_multiple_builder_errors_aggregated(self) -> None:
        """Errors from multiple builders are all collected."""
        app = _make_app()

        @app.graph_workflow_builder('builder_a')
        def builder_a(*, x: int) -> GraphWorkflowSpec[NoGraphOutput]:
            raise NotImplementedError  # pragma: no cover

        @app.graph_workflow_builder('builder_b')
        def builder_b(*, y: str) -> GraphWorkflowSpec[NoGraphOutput]:
            raise NotImplementedError  # pragma: no cover

        errors = app._check_graph_workflow_builders()
        assert len(errors) == 2
        codes = {e.code for e in errors}
        assert codes == {HorsiesErrorCode.WORKFLOW_CHECK_CASES_REQUIRED}

    def test_builder_horsies_error_collected_directly(self) -> None:
        """HorsiesError from builder is collected as-is (not wrapped)."""
        app = _make_app()

        @app.graph_workflow_builder('my_builder')
        def my_builder() -> GraphWorkflowSpec[NoGraphOutput]:
            raise ConfigurationError(
                message='bad config in builder',
                code=HorsiesErrorCode.DATABASE_INVALID_URL,
            )

        errors = app._check_graph_workflow_builders()
        assert len(errors) == 1
        assert errors[0].code == HorsiesErrorCode.DATABASE_INVALID_URL


# =============================================================================
# Integration: check() wiring tests
# =============================================================================


class TestCheckIntegration:
    """Tests that the builder check phase is wired into Horsies.check()."""

    def test_builder_errors_surface_in_check(self) -> None:
        """Builder check errors appear in check() output."""
        app = _make_app()

        @app.graph_workflow_builder('missing_cases_builder')
        def missing_cases_builder(*, x: int) -> GraphWorkflowSpec[NoGraphOutput]:
            raise NotImplementedError  # pragma: no cover

        # No modules to import, so import phase passes
        errors = app.check(live=False).refusals
        assert len(errors) == 1
        assert errors[0].code == HorsiesErrorCode.WORKFLOW_CHECK_CASES_REQUIRED

    def test_check_passes_with_valid_builder(self) -> None:
        """check() passes when builder is valid and produces no errors."""
        app = _make_app()
        leaf = _register_leaf(app)

        @app.graph_workflow_builder('good_builder')
        def good_builder() -> GraphWorkflowSpec[NoGraphOutput]:
            return app.graph_workflow(nodes=[TaskNode(function=leaf)])

        errors = app.check(live=False).refusals
        assert errors == []

    def test_import_errors_block_builder_phase(self) -> None:
        """If imports fail, builder phase is never reached."""
        app = _make_app()
        leaf = _register_leaf(app)
        call_count = 0

        @app.graph_workflow_builder('my_builder')
        def my_builder() -> GraphWorkflowSpec[NoGraphOutput]:
            nonlocal call_count
            call_count += 1
            return app.graph_workflow(nodes=[TaskNode(function=leaf)])

        # Register a non-existent module
        app.discover_tasks(['/nonexistent/module.py'])
        errors = app.check(live=False).refusals
        # Import error should be returned
        assert len(errors) >= 1
        # Builder should NOT have been called
        assert call_count == 0


def _make_custom_app(*queues: tuple[str, int]) -> Horsies:
    """CUSTOM-mode app with the given (name, priority) queues."""
    return Horsies(
        config=AppConfig(
            database_outage_tolerance=OutageTolerance.none(),
            idempotency_key_horizon=timedelta(days=1),
            database=PostgresConfig(
                database_url='postgresql://user:pass@localhost/db',
            ),
            queue_mode=QueueMode.CUSTOM,
            custom_queues=[
                CustomQueueConfig(name=n, priority=p) for n, p in queues
            ],
        ),
    )


class TestNodeBindingInCheck:
    """check() binds builder-returned spec nodes — the same resolver runtime uses.

    A builder may return a GraphWorkflowSpec(...) built directly, which
    bypasses the binding of app.graph_workflow(). check() must exercise that
    binding so invalid queues surface at check time, not at enqueue time.
    """

    def test_valid_queue_binds_and_passes(self) -> None:
        """A node on a valid CUSTOM queue binds cleanly — check reports nothing."""
        app = _make_custom_app(('scraping', 30))

        @app.graph_workflow_builder('valid_builder')
        def valid_builder() -> GraphWorkflowSpec[NoGraphOutput]:
            return GraphWorkflowSpec(
                name='valid_builder',
                nodes=[
                    TaskNode(
                        function=mock.MagicMock(
                            task_name='scrape', queue='scraping',
                        ),
                    ),
                ],
            )

        assert app.check(live=False).refusals == []

    def test_invalid_queue_caught_at_check(self) -> None:
        """A node on an unknown queue fails check with TASK_INVALID_QUEUE."""
        app = _make_custom_app(('scraping', 30))

        @app.graph_workflow_builder('invalid_builder')
        def invalid_builder() -> GraphWorkflowSpec[NoGraphOutput]:
            return GraphWorkflowSpec(
                name='invalid_builder',
                nodes=[
                    TaskNode(
                        function=mock.MagicMock(
                            task_name='scrape', queue='nonexistent',
                        ),
                    ),
                ],
            )

        errors = app.check(live=False).refusals
        assert len(errors) == 1
        assert errors[0].code == HorsiesErrorCode.TASK_INVALID_QUEUE


def _refuse(value: int) -> int:
    raise ValueError(f'refused {value}')


def _broken(value: int) -> int:
    raise KeyError(value)


def _mock_fn(queue: str) -> Any:
    """A mock task fn carrying a queue name, for TaskNode binding tests."""
    return mock.MagicMock(task_name=f'task_{queue}', queue=queue)


class TestRecursiveChildBindingInCheck:
    """check() expands statically-parameterized child graph nodes and validates
    their nodes — catching invalid queues nested in child graphs.

    Only static children (no args_from, no from_node markers) are expanded;
    runtime-parameterized ones are skipped (their builder needs dependency
    results absent at check). Cycles are guarded by builder name and inputs.
    Each test reads the findings of the parent builder alone
    (``_check_one_builder``), because the child builders are registered and
    check builds them on their own as well.
    """

    def test_nested_child_invalid_queue_caught(self) -> None:
        """An invalid queue in a nested child fails check."""
        app = _make_custom_app(('scraping', 30))

        @app.graph_workflow_builder('child')
        def child() -> GraphWorkflowSpec[Any]:
            bad = TaskNode(function=_mock_fn('ghost'), node_id='bad')
            return GraphWorkflowSpec(name='child', nodes=[bad], output=bad)

        @app.graph_workflow_builder('parent_builder')
        def parent_builder() -> GraphWorkflowSpec[NoGraphOutput]:
            return app.graph_workflow(nodes=[child.node()()])

        errors = app._check_one_builder(parent_builder)
        assert len(errors) == 1
        assert errors[0].code == HorsiesErrorCode.TASK_INVALID_QUEUE

    def test_nested_valid_subworkflow_passes(self) -> None:
        """A nested child whose nodes bind cleanly reports nothing."""
        app = _make_custom_app(('scraping', 30))

        @app.graph_workflow_builder('child_ok')
        def child_ok() -> GraphWorkflowSpec[Any]:
            ok = TaskNode(function=_mock_fn('scraping'), node_id='ok')
            return GraphWorkflowSpec(name='child_ok', nodes=[ok], output=ok)

        @app.graph_workflow_builder('parent_ok')
        def parent_ok() -> GraphWorkflowSpec[NoGraphOutput]:
            return app.graph_workflow(nodes=[child_ok.node()()])

        assert app._check_one_builder(parent_ok) == []

    def test_a_child_gets_the_declared_types_from_static_kwargs(self) -> None:
        """check() builds the child from the engine's read of the stored row, so
        a list stays a list, a dict stays a dict, and a default is validated."""
        app = _make_custom_app(('scraping', 30))
        seen: list[tuple[object, object, object]] = []

        def take(*, values: list[int], shape: dict[str, int]) -> None:
            _ = values, shape

        leaf_fn = _mock_fn('scraping')
        leaf_fn._original_function = take

        @app.graph_workflow_builder('child_containers')
        def child_containers(
            *,
            values: list[int],
            shape: dict[str, int],
            label: Annotated[str, AfterValidator(str.upper)] = 'a',
        ) -> GraphWorkflowSpec[Any]:
            seen.append((values, shape, label))
            leaf = TaskNode(
                function=leaf_fn,
                node_id='leaf',
                kwargs={'values': values, 'shape': shape},
            )
            return GraphWorkflowSpec(name='child_containers', nodes=[leaf], output=leaf)

        @app.graph_workflow_builder('parent_containers')
        def parent_containers() -> GraphWorkflowSpec[NoGraphOutput]:
            sub = child_containers.node()(values=[1, 2], shape={'a': 1})
            return app.graph_workflow(nodes=[sub])

        assert app._check_one_builder(parent_containers) == []
        assert seen == [([1, 2], {'a': 1}, 'A')]
        assert type(seen[0][0]) is list
        assert type(seen[0][1]) is dict

    def test_a_default_that_its_validator_refuses_is_a_finding(self) -> None:
        """At run time this fails the parent node, so check reports it."""
        app = _make_custom_app(('scraping', 30))

        @app.graph_workflow_builder('child_refused_default')
        def child_refused_default(
            *,
            x: Annotated[int, AfterValidator(_refuse)] = 1,
        ) -> GraphWorkflowSpec[NoGraphOutput]:
            raise AssertionError('the check must stop before the build')

        @app.graph_workflow_builder('parent_refused_default')
        def parent_refused_default() -> GraphWorkflowSpec[NoGraphOutput]:
            return app.graph_workflow(nodes=[child_refused_default.node()()])

        errors = app._check_one_builder(parent_refused_default)

        assert [error.code for error in errors] == [
            HorsiesErrorCode.WORKFLOW_KWARGS_NOT_SERIALIZABLE,
        ]
        assert 'do not fit the builder parameters' in str(errors[0])

    def test_a_validator_that_raises_on_a_default_does_not_stop_the_boot(
        self,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """An exception is no verdict on the value: a validator can need a service
        that is down at boot. It does not stop the process, and it is not silent."""
        app = _make_custom_app(('scraping', 30))

        @app.graph_workflow_builder('child_broken_validator')
        def child_broken_validator(
            *,
            x: Annotated[int, AfterValidator(_broken)] = 1,
        ) -> GraphWorkflowSpec[NoGraphOutput]:
            raise AssertionError('the check must stop before the build')

        @app.graph_workflow_builder('parent_broken_validator')
        def parent_broken_validator() -> GraphWorkflowSpec[NoGraphOutput]:
            return app.graph_workflow(nodes=[child_broken_validator.node()()])

        with caplog.at_level(logging.WARNING):
            assert app._check_one_builder(parent_broken_validator) == []

        warned = [
            record.getMessage()
            for record in caplog.records
            if record.levelno == logging.WARNING
        ]
        assert len(warned) == 1
        assert 'child_broken_validator' in warned[0]
        assert 'KeyError' in warned[0]

    def test_a_build_that_raises_stays_out_of_scope(self) -> None:
        """A failure in user code surfaces through the child's own check or at
        run time. It is not a finding of the walk of the parent."""
        app = _make_custom_app(('scraping', 30))

        @app.graph_workflow_builder('child_raises')
        def child_raises(*, x: int = 1) -> GraphWorkflowSpec[NoGraphOutput]:
            raise KeyError('user code')

        @app.graph_workflow_builder('parent_raises')
        def parent_raises() -> GraphWorkflowSpec[NoGraphOutput]:
            return app.graph_workflow(nodes=[child_raises.node()()])

        assert app._check_one_builder(parent_raises) == []

    def test_a_child_problem_is_found_for_each_set_of_static_kwargs(self) -> None:
        """The cycle guard keys on the stored kwargs, so a second set is checked."""
        app = _make_custom_app(('scraping', 30))
        seen: list[int] = []

        @app.graph_workflow_builder('child_each_kwarg')
        def child_each_kwarg(*, n: int) -> GraphWorkflowSpec[Any]:
            seen.append(n)
            leaf = TaskNode(function=_mock_fn('scraping'), node_id='leaf')
            return GraphWorkflowSpec(name='child_each_kwarg', nodes=[leaf], output=leaf)

        @app.graph_workflow_builder('parent_each_kwarg')
        def parent_each_kwarg() -> GraphWorkflowSpec[NoGraphOutput]:
            first = child_each_kwarg.node(node_id='a')(n=1)
            second = child_each_kwarg.node(node_id='b')(n=2)
            same = child_each_kwarg.node(node_id='c')(n=1)
            return app.graph_workflow(nodes=[first, second, same])

        assert app._check_one_builder(parent_each_kwarg) == []
        assert sorted(set(seen)) == [1, 2]

    def test_runtime_parameterized_subworkflow_skipped(self) -> None:
        """A runtime-parameterized (args_from) child is not expanded.

        Even though its child has an invalid queue, check cannot statically
        build it, so it reports nothing rather than a false positive.
        """
        app = _make_custom_app(('scraping', 30))

        @app.graph_workflow_builder('child_rt')
        def child_rt(*, v: TaskOutcome[int, TaskError]) -> GraphWorkflowSpec[Any]:
            bad = TaskNode(function=_mock_fn('ghost'), node_id='bad')
            return GraphWorkflowSpec(name='child_rt', nodes=[bad], output=bad)

        @app.graph_workflow_builder('parent_rt')
        def parent_rt() -> GraphWorkflowSpec[NoGraphOutput]:
            source_fn = _mock_fn('scraping')
            source_fn.task_ok_type = int
            src = TaskNode(function=source_fn, node_id='src')
            sub = child_rt.node(waits_for=[src])(v=from_node(src))
            return app.graph_workflow(nodes=[src, sub])

        assert app._check_one_builder(parent_rt) == []

    def test_self_referential_subworkflow_terminates(self) -> None:
        """A child graph that references itself with the same kwargs ends the
        walk, and check reports it: at run time its nesting never ends."""
        app = _make_custom_app(('scraping', 30))

        @app.graph_workflow_builder('recur')
        def recur() -> GraphWorkflowSpec[NoGraphOutput]:
            t = TaskNode(function=_mock_fn('scraping'), node_id='t')
            child = recur.node(node_id='self')()
            return app.graph_workflow(nodes=[t, child])

        @app.graph_workflow_builder('parent_recur')
        def parent_recur() -> GraphWorkflowSpec[NoGraphOutput]:
            return app.graph_workflow(nodes=[recur.node()()])

        # Cycle guard: returns without hanging or RecursionError, with HRS-037.
        errors = app._check_one_builder(parent_recur)
        assert [error.code for error in errors] == [
            HorsiesErrorCode.WORKFLOW_SUBWORKFLOW_SELF_NESTING
        ]

    def test_param_varying_self_reference_invalid_queue_caught(self) -> None:
        """A builder self-referencing with DIFFERENT kwargs is not deduped away.

        Regression: keying the cycle guard on the builder name alone skipped the
        parameter-varying recursion, so an invalid queue nested at depth>0
        escaped check. The guard is keyed on (builder name, kwargs) so the
        depth-1 instance is still validated.
        """
        app = _make_custom_app(('scraping', 30))

        @app.graph_workflow_builder('recur_pv')
        def recur_pv(*, depth: int = 0) -> GraphWorkflowSpec[NoGraphOutput]:
            if depth == 0:
                # Valid at depth 0; recurse into the SAME builder with
                # different kwargs that bind an invalid queue at depth 1.
                t = TaskNode(function=_mock_fn('scraping'), node_id='t0')
                deeper = recur_pv.node(node_id='deeper')(depth=1)
                return app.graph_workflow(nodes=[t, deeper])
            bad = TaskNode(function=_mock_fn('ghost'), node_id='bad')
            return GraphWorkflowSpec(name='recur_pv', nodes=[bad])

        @app.graph_workflow_builder('parent_pv')
        def parent_pv() -> GraphWorkflowSpec[NoGraphOutput]:
            return app.graph_workflow(nodes=[recur_pv.node()(depth=0)])

        codes = [e.code for e in app._check_one_builder(parent_pv)]
        assert HorsiesErrorCode.TASK_INVALID_QUEUE in codes

    def test_nested_child_single_structural_error_surfaces(self) -> None:
        """A nested static child that fails with ONE structural error surfaces it.

        Regression: catching only ConfigurationError let a single
        WorkflowValidationError (e.g. empty tasks) from a child builder be
        swallowed, while multi-error failures surfaced — an inconsistent
        contract. Static recursion now validates the whole child spec.
        """
        app = _make_custom_app(('scraping', 30))

        @app.graph_workflow_builder('empty_child')
        def empty_child() -> GraphWorkflowSpec[NoGraphOutput]:
            return GraphWorkflowSpec(name='empty_child', nodes=[])  # WORKFLOW_NO_NODES

        @app.graph_workflow_builder('parent_empty')
        def parent_empty() -> GraphWorkflowSpec[NoGraphOutput]:
            return app.graph_workflow(nodes=[empty_child.node()()])

        codes = [e.code for e in app._check_one_builder(parent_empty)]
        assert HorsiesErrorCode.WORKFLOW_NO_NODES in codes

    def test_nested_child_multi_error_surfaces_all(self) -> None:
        """A nested static child failing with MULTIPLE errors surfaces them all."""
        app = _make_custom_app(('scraping', 30))

        @app.graph_workflow_builder('multi_bad')
        def multi_bad() -> GraphWorkflowSpec[NoGraphOutput]:
            # Two distinct invalid-queue nodes → collected together.
            a = TaskNode(function=_mock_fn('ghost1'), node_id='a')
            b = TaskNode(function=_mock_fn('ghost2'), node_id='b')
            return app.graph_workflow(nodes=[a, b])

        @app.graph_workflow_builder('parent_multi')
        def parent_multi() -> GraphWorkflowSpec[NoGraphOutput]:
            return app.graph_workflow(nodes=[multi_bad.node()()])

        codes = [e.code for e in app._check_one_builder(parent_multi)]
        # Both invalid-queue nodes reported (not just the first).
        assert codes.count(HorsiesErrorCode.TASK_INVALID_QUEUE) == 2
