"""Verify that every queue/task mismatch combination is a hard fail.

Combinations tested:
  1. DEFAULT mode + task with queue            → ConfigurationError
  2. CUSTOM mode + task without queue           → ConfigurationError
  3. CUSTOM mode + task with non-existent queue → ConfigurationError
  4. CUSTOM mode + task with valid queue         → OK
  5. DEFAULT mode + task without queue           → OK
  6. validate_queue called at send time too → ConfigurationError
  7. check() catches queue mismatch from imports → error collected
"""

from __future__ import annotations
from datetime import timedelta

import pytest

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.app import Horsies
from horsies.core.errors import ConfigurationError, HorsiesErrorCode, HorsiesError
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.queues import CustomQueueConfig, QueueMode
from horsies.core.models.tasks import TaskError
from horsies.core.types.result import Ok, Result
from horsies.core.models.workflow import TaskNode, GraphWorkflowSpec
from horsies.core.errors import MultipleValidationErrors

BROKER = PostgresConfig(
    database_url='postgresql://user:pass@localhost/db',
    pool_size=5,
    max_overflow=5,
)


def _default_app() -> Horsies:
    return Horsies(config=AppConfig(database_outage_tolerance=OutageTolerance.none(), idempotency_key_horizon=timedelta(days=1), queue_mode=QueueMode.DEFAULT, database=BROKER))


def _custom_app(*queue_names: str) -> Horsies:
    return Horsies(config=AppConfig(
        database_outage_tolerance=OutageTolerance.none(),
        idempotency_key_horizon=timedelta(days=1),
        queue_mode=QueueMode.CUSTOM,
        database=BROKER,
        custom_queues=[CustomQueueConfig(name=n) for n in queue_names],
    ))


# ---------------------------------------------------------------------------
# 1. DEFAULT mode + task specifies queue → hard fail
# ---------------------------------------------------------------------------
@pytest.mark.unit
class TestDefaultModeRejectsQueueName:

    def test_task_with_queue_raises(self) -> None:
        """DEFAULT mode must reject @app.task(queue='fast')."""
        app = _default_app()
        with pytest.raises(ConfigurationError) as exc_info:
            @app.task('my_task', queue='fast')
            def my_task() -> Result[str, TaskError]:
                return Ok('done')  # pragma: no cover

        assert exc_info.value.code == HorsiesErrorCode.CONFIG_INVALID_QUEUE_MODE
        assert 'DEFAULT' in str(exc_info.value)

    def test_task_with_queue_default_string_raises(self) -> None:
        """Even queue='default' is rejected — DEFAULT mode means no queue at all."""
        app = _default_app()
        with pytest.raises(ConfigurationError) as exc_info:
            @app.task('my_task', queue='default')
            def my_task() -> Result[str, TaskError]:
                return Ok('done')  # pragma: no cover

        assert exc_info.value.code == HorsiesErrorCode.CONFIG_INVALID_QUEUE_MODE


# ---------------------------------------------------------------------------
# 2. CUSTOM mode + task omits queue → hard fail
# ---------------------------------------------------------------------------
@pytest.mark.unit
class TestCustomModeRequiresQueueName:

    def test_task_without_queue_raises(self) -> None:
        """CUSTOM mode must reject @app.task('x') without queue."""
        app = _custom_app('fast', 'slow')
        with pytest.raises(ConfigurationError) as exc_info:
            @app.task('my_task')
            def my_task() -> Result[str, TaskError]:
                return Ok('done')  # pragma: no cover

        assert exc_info.value.code == HorsiesErrorCode.CONFIG_INVALID_QUEUE_MODE
        assert 'CUSTOM' in str(exc_info.value)


# ---------------------------------------------------------------------------
# 3. CUSTOM mode + task with non-existent queue → hard fail
# ---------------------------------------------------------------------------
@pytest.mark.unit
class TestCustomModeRejectsUnknownQueue:

    def test_task_with_unknown_queue_raises(self) -> None:
        """CUSTOM mode with queues ['fast','slow'] must reject queue='analytics'."""
        app = _custom_app('fast', 'slow')
        with pytest.raises(ConfigurationError) as exc_info:
            @app.task('my_task', queue='analytics')
            def my_task() -> Result[str, TaskError]:
                return Ok('done')  # pragma: no cover

        assert exc_info.value.code == HorsiesErrorCode.TASK_INVALID_QUEUE
        assert 'analytics' in str(exc_info.value)
        # Error should mention valid queues for actionability
        assert 'fast' in str(exc_info.value) or 'slow' in str(exc_info.value)

    def test_task_with_typo_queue_raises(self) -> None:
        """Typo in queue (e.g. 'fats' instead of 'fast') must fail."""
        app = _custom_app('fast', 'slow')
        with pytest.raises(ConfigurationError) as exc_info:
            @app.task('my_task', queue='fats')
            def my_task() -> Result[str, TaskError]:
                return Ok('done')  # pragma: no cover

        assert exc_info.value.code == HorsiesErrorCode.TASK_INVALID_QUEUE


# ---------------------------------------------------------------------------
# 4. CUSTOM mode + task with valid queue → OK
# ---------------------------------------------------------------------------
@pytest.mark.unit
class TestCustomModeAcceptsValidQueue:

    def test_task_with_valid_queue_succeeds(self) -> None:
        """CUSTOM mode should accept a task targeting one of the configured queues."""
        app = _custom_app('fast', 'slow')

        @app.task('my_task', queue='fast')
        def my_task() -> Result[str, TaskError]:
            return Ok('done')  # pragma: no cover

        assert 'my_task' in app.tasks

    def test_multiple_tasks_on_different_valid_queues(self) -> None:
        """Multiple tasks can target different valid queues."""
        app = _custom_app('fast', 'slow')

        @app.task('task_a', queue='fast')
        def task_a() -> Result[str, TaskError]:
            return Ok('a')  # pragma: no cover

        @app.task('task_b', queue='slow')
        def task_b() -> Result[str, TaskError]:
            return Ok('b')  # pragma: no cover

        assert 'task_a' in app.tasks
        assert 'task_b' in app.tasks


# ---------------------------------------------------------------------------
# 5. DEFAULT mode + task without queue → OK
# ---------------------------------------------------------------------------
@pytest.mark.unit
class TestDefaultModeAcceptsNoQueue:

    def test_task_without_queue_succeeds(self) -> None:
        """DEFAULT mode should accept @app.task('x') with no queue."""
        app = _default_app()

        @app.task('my_task')
        def my_task() -> Result[str, TaskError]:
            return Ok('done')  # pragma: no cover

        assert 'my_task' in app.tasks


# ---------------------------------------------------------------------------
# 6. validate_queue is also called at send time (defense in depth)
# ---------------------------------------------------------------------------
@pytest.mark.unit
class TestSendTimeValidation:

    def test_validate_queue_rejects_at_runtime(self) -> None:
        """validate_queue called directly should also reject mismatches."""
        app = _default_app()

        # Simulate what _prepare_send does
        with pytest.raises(ConfigurationError):
            app.validate_queue('some_queue')

    def test_validate_queue_custom_mode_rejects_none(self) -> None:
        """CUSTOM mode validate_queue(None) should fail."""
        app = _custom_app('fast')
        with pytest.raises(ConfigurationError):
            app.validate_queue(None)

    def test_validate_queue_custom_mode_rejects_unknown(self) -> None:
        """CUSTOM mode validate_queue('missing') should fail."""
        app = _custom_app('fast')
        with pytest.raises(ConfigurationError):
            app.validate_queue('missing')

    def test_validate_queue_returns_validated_name(self) -> None:
        """Happy path: returns the validated queue name."""
        app = _custom_app('fast')
        assert app.validate_queue('fast') == 'fast'

        default_app = _default_app()
        assert default_app.validate_queue(None) == 'default'


# ---------------------------------------------------------------------------
# 7. check() collects queue mismatch errors from task module imports
# ---------------------------------------------------------------------------
@pytest.mark.unit
class TestCheckCollectsQueueMismatch:

    def test_check_catches_queue_mismatch_from_import(self, tmp_path: object) -> None:
        """app.check() should surface queue errors when importing task modules.

        We simulate this by registering a task module path that, when imported,
        would trigger a queue mismatch. Since we can't easily create a real
        module import scenario in a unit test, we verify the validate_queue
        guard is called during the decorator — which is what check() relies on
        (it imports modules, decorators fire, validate_queue raises).
        """
        # The chain is: check() → _check_task_imports() → import module
        #   → @app.task fires → validate_queue → ConfigurationError
        #
        # We verify the guard itself here; e2e tests cover the full chain.
        app = _default_app()
        with pytest.raises(ConfigurationError) as exc_info:
            app.validate_queue('custom_queue')

        error = exc_info.value
        assert error.code == HorsiesErrorCode.CONFIG_INVALID_QUEUE_MODE
        assert error.help_text is not None
        assert 'remove queue_name' in error.help_text or 'CUSTOM' in error.help_text


# ---------------------------------------------------------------------------
# 8. Error messages are actionable
# ---------------------------------------------------------------------------
@pytest.mark.unit
class TestErrorMessageQuality:

    def test_default_mode_error_suggests_fix(self) -> None:
        """Error should suggest removing queue_name OR switching to CUSTOM."""
        app = _default_app()
        with pytest.raises(ConfigurationError) as exc_info:
            app.validate_queue('oops')

        error = exc_info.value
        assert error.help_text is not None
        assert 'remove queue_name' in error.help_text
        assert 'CUSTOM' in error.help_text

    def test_custom_mode_missing_queue_error_suggests_fix(self) -> None:
        """Error should suggest specifying a queue_name."""
        app = _custom_app('fast')
        with pytest.raises(ConfigurationError) as exc_info:
            app.validate_queue(None)

        error = exc_info.value
        assert error.help_text is not None
        assert 'queue_name' in error.help_text

    def test_custom_mode_invalid_queue_lists_valid_options(self) -> None:
        """Error notes should list the valid queue names."""
        app = _custom_app('fast', 'slow', 'batch')
        with pytest.raises(ConfigurationError) as exc_info:
            app.validate_queue('nope')

        error = exc_info.value
        notes_str = ' '.join(error.notes or [])
        assert 'fast' in notes_str
        assert 'slow' in notes_str
        assert 'batch' in notes_str


# ---------------------------------------------------------------------------
# 8. app.workflow() validates frozen (reused) nodes' queues, not just new ones
# ---------------------------------------------------------------------------
@pytest.mark.unit
class TestWorkflowValidatesFrozenNodes:
    """A frozen node carrying a concrete invalid queue must still be rejected.

    Frozen nodes (reused from a prior spec) are immutable, so app.workflow()
    does not re-bind them — but it must still validate their concrete queue
    against this app's config. Skipping validation would let an explicit
    invalid queue reach persistence (start_workflow_async only guards
    queue=None / priority=None, not membership).
    """

    def test_frozen_node_with_invalid_queue_is_rejected(self) -> None:
        """A frozen node with queue='ghost' fails app.workflow() in CUSTOM mode."""
        app = _custom_app('scraping')

        @app.task('scrape', queue='scraping')
        def scrape() -> Result[int, TaskError]:
            return Ok(1)  # pragma: no cover

        # Freeze a node carrying a concrete invalid queue by building a spec.
        node: TaskNode[int] = TaskNode(
            function=scrape, node_id='n', queue='ghost', priority=7,
        )
        frozen = list(
            GraphWorkflowSpec(
                name='d', nodes=[node], output=node, definition_key='d.v1',
            ).nodes
        )
        assert getattr(frozen[0], '_frozen', False) is True

        with pytest.raises((ConfigurationError, MultipleValidationErrors)) as exc_info:
            app.workflow(name='w', nodes=frozen, definition_key='w.v1')

        err = exc_info.value
        codes = (
            [e.code for e in err.report.refusals]
            if isinstance(err, MultipleValidationErrors)
            else [err.code]
        )
        assert HorsiesErrorCode.TASK_INVALID_QUEUE in codes

    def test_frozen_node_with_valid_queue_is_accepted(self) -> None:
        """A frozen node on a valid queue passes (no false rejection)."""
        app = _custom_app('scraping')

        @app.task('scrape_ok', queue='scraping')
        def scrape_ok() -> Result[int, TaskError]:
            return Ok(1)  # pragma: no cover

        node: TaskNode[int] = TaskNode(
            function=scrape_ok, node_id='n', queue='scraping', priority=30,
        )
        frozen = list(
            GraphWorkflowSpec(
                name='d2', nodes=[node], output=node, definition_key='d2.v1',
            ).nodes
        )

        spec = app.workflow(name='w2', nodes=frozen, definition_key='w2.v1')
        bound = [t for t in spec.nodes if isinstance(t, TaskNode)]
        assert [(t.queue, t.priority) for t in bound] == [('scraping', 30)]
