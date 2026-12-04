"""Integration tests for args_from data injection."""

from __future__ import annotations

from datetime import datetime
from typing import Any
from uuid import UUID

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from horsies.core.app import Horsies
from horsies import AllowFailed
from horsies.core.brokers.postgres import PostgresBroker
from horsies.core.models.outcome import Failed, Succeeded, TaskOutcome
from horsies.core.models.tasks import TaskError
from horsies.core.models.workflow import TaskNode, GraphWorkflowSpec
from horsies.core.codec.json_io import loads_json
from horsies.core.codec.typed import decode_task_result
from horsies.core.worker.current import set_current_app
from horsies.core.worker.child_runner import _run_task_entry
from horsies.core.worker.child_frames import NoTraceCarrier
from horsies.core.worker.task_loop import TaskLoop
from horsies.core.types.result import Err, Ok, Result

from .conftest import (
    finish_task,
    make_simple_task,
    make_args_receiver_task,
    make_recovery_task,
    make_multi_args_receiver_task,
    make_failing_task,
    make_workflow_spec,
    start_ok,
)
from horsies.core.worker.child_runner import RunTheTask
from tests.fixtures.run_return import wire_of


@pytest.mark.integration
@pytest.mark.asyncio(loop_scope='function')
class TestArgsFromInjection:
    """Tests for args_from data injection."""

    @pytest_asyncio.fixture
    async def setup(
        self,
        session: AsyncSession,
        broker: PostgresBroker,
        app: Horsies,
    ) -> tuple[AsyncSession, PostgresBroker, Horsies]:
        """Clean tables and return fixtures."""
        await session.execute(text('TRUNCATE horsies_graph_nodes, horsies_runs, horsies_tasks CASCADE'))
        await session.commit()
        return session, broker, app

    async def _claim_task(
        self,
        session: AsyncSession,
        task_id: str,
        worker_id: str,
    ) -> datetime:
        """Helper to claim a task for a worker (required before _run_task_entry).

        Returns the claim time, as the claim of a worker returns it.
        """
        claimed_at = (
            await session.execute(
                text("""
                    UPDATE horsies_tasks
                    SET status = 'CLAIMED',
                        claimed_at = NOW(),
                        claimed_by_worker_id = :worker_id,
                        claim_expires_at = NOW() + INTERVAL '1 hour',
                        attempt_claims = 1,
                        first_claimed_at = NOW()
                    WHERE id = :task_id
                    RETURNING claimed_at
                """),
                {'task_id': task_id, 'worker_id': worker_id},
            )
        ).scalar_one()
        await session.commit()
        assert isinstance(claimed_at, datetime)
        return claimed_at

    async def _get_task_kwargs(
        self,
        session: AsyncSession,
        workflow_id: str,
        task_index: int,
    ) -> dict[str, Any]:
        """Get kwargs stored in the tasks table for the workflow task."""
        # First get the task_id
        wt_result = await session.execute(
            text("""
                SELECT task_id FROM horsies_graph_nodes
                WHERE run_id = :wf_id AND node_index = :idx
            """),
            {'wf_id': workflow_id, 'idx': task_index},
        )
        row = wt_result.fetchone()
        if not row or not row[0]:
            return {}

        # Then get kwargs from tasks table
        task_result = await session.execute(
            text('SELECT input FROM horsies_tasks WHERE id = :tid'),
            {'tid': row[0]},
        )
        task_row = task_result.fetchone()
        if not task_row or not task_row[0]:
            return {}

        return loads_json(task_row[0]).unwrap()

    async def test_single_args_from_injects_ok_taskresult(
        self,
        setup: tuple[AsyncSession, PostgresBroker, Horsies],
    ) -> None:
        """Single kwarg injected from dep: marker, structure, and value."""
        session, broker, app = setup
        task_a = make_simple_task(app, 'single_args_a')
        task_b = make_args_receiver_task(app, 'single_args_b')

        node_a = TaskNode(function=task_a, kwargs={'value': 5})
        node_b = TaskNode(
            function=task_b,
            waits_for=[node_a],
            args_from={'input_result': node_a},
        )

        spec = make_workflow_spec(
            broker=broker, name='single_args', tasks=[node_a, node_b]
        )

        handle = await start_ok(spec, broker)

        # Complete A with result
        await finish_task(session, broker, str(handle.workflow_id), 0, Ok(42))

        # Check wrapper: key present with the result envelope marker
        kwargs = await self._get_task_kwargs(session, str(handle.workflow_id), 1)
        assert 'input_result' in kwargs
        assert kwargs['input_result']['__h_taskresult_envelope__'] is True

        # Check inner data: full result envelope with ok value
        injected = kwargs['input_result']['inner']
        assert isinstance(injected, dict)
        assert injected['__h_task_result__'] is True
        assert injected.get('ok') == 42
        assert 'err' not in injected or injected['err'] is None

    async def test_multiple_args_from(
        self,
        setup: tuple[AsyncSession, PostgresBroker, Horsies],
    ) -> None:
        """Multiple kwargs from multiple deps."""
        session, broker, app = setup
        task_a = make_simple_task(app, 'multi_args_a')
        task_b = make_simple_task(app, 'multi_args_b')
        task_c = make_multi_args_receiver_task(app, 'multi_args_c')

        node_a = TaskNode(function=task_a, kwargs={'value': 5})
        node_b = TaskNode(function=task_b, kwargs={'value': 10})
        node_c = TaskNode(
            function=task_c,
            waits_for=[node_a, node_b],
            args_from={'first': node_a, 'second': node_b},
        )

        spec = make_workflow_spec(
            broker=broker, name='multi_args', tasks=[node_a, node_b, node_c]
        )

        handle = await start_ok(spec, broker)

        # Complete both roots
        await finish_task(session, broker, str(handle.workflow_id), 0, Ok(100))
        await finish_task(session, broker, str(handle.workflow_id), 1, Ok(200))

        # Check C's kwargs
        kwargs = await self._get_task_kwargs(session, str(handle.workflow_id), 2)
        assert 'first' in kwargs
        assert 'second' in kwargs
        assert kwargs['first']['__h_taskresult_envelope__'] is True
        assert kwargs['second']['__h_taskresult_envelope__'] is True

    async def test_args_from_err_result(
        self,
        setup: tuple[AsyncSession, PostgresBroker, Horsies],
    ) -> None:
        """Failed outcome injected (with allow_failed_dependencies=AllowFailed.ALL)."""
        session, broker, app = setup
        task_a = make_failing_task(app, 'err_result_a')
        task_b = make_recovery_task(app, 'err_result_b')

        node_a = TaskNode(function=task_a)
        node_b = TaskNode(
            function=task_b,
            waits_for=[node_a],
            args_from={'input_result': node_a},
            allow_failed_dependencies=AllowFailed.ALL,  # Required to receive failed result
        )

        spec = make_workflow_spec(
            broker=broker, name='err_result', tasks=[node_a, node_b]
        )

        handle = await start_ok(spec, broker)

        # Complete A with failure
        await finish_task(
            session,
            broker,
            str(handle.workflow_id),
            0,
            Err(TaskError(code='TEST_FAIL', message='Test failure')),
        )

        # B should be enqueued (allow_failed_dependencies=AllowFailed.ALL)
        status_result = await session.execute(
            text("""
                SELECT status FROM horsies_graph_nodes
                WHERE run_id = :wf_id AND node_index = 1
            """),
            {'wf_id': handle.workflow_id},
        )
        assert status_result.fetchone()[0] == 'ENQUEUED'

        # Get B's kwargs - should contain the failed result envelope
        kwargs = await self._get_task_kwargs(session, str(handle.workflow_id), 1)
        injected = kwargs['input_result']['inner']
        assert injected['__h_task_result__'] is True
        assert injected['err'] is not None

    async def test_args_from_with_static_kwargs(
        self,
        setup: tuple[AsyncSession, PostgresBroker, Horsies],
    ) -> None:
        """args_from merged with static kwargs."""
        session, broker, app = setup

        # Create a task that accepts both static and injected args
        @app.task(name='static_and_injected')
        def static_and_injected(
            *, static_value: int,
            input_result: TaskOutcome[int, TaskError] | None = None,
        ) -> Result[int, TaskError]:
            match input_result:
                case Succeeded(value=value):
                    base = value
                case Failed() | None:
                    base = 0
            return Ok(static_value + base)

        task_a = make_simple_task(app, 'static_a')

        node_a = TaskNode(function=task_a, kwargs={'value': 5})
        node_b = TaskNode(
            function=static_and_injected,
            kwargs={'static_value': 100},  # Static kwarg
            waits_for=[node_a],
            args_from={'input_result': node_a},  # Injected kwarg
        )

        spec = make_workflow_spec(
            broker=broker, name='static_merged', tasks=[node_a, node_b]
        )

        handle = await start_ok(spec, broker)

        # Complete A
        await finish_task(session, broker, str(handle.workflow_id), 0, Ok(50))

        # Get B's kwargs - should have both static and injected
        kwargs = await self._get_task_kwargs(session, str(handle.workflow_id), 1)
        assert kwargs.get('static_value') == 100
        assert 'input_result' in kwargs

    async def test_args_from_same_dep_multiple_kwargs(
        self,
        setup: tuple[AsyncSession, PostgresBroker, Horsies],
    ) -> None:
        """Same dep mapped to multiple kwargs (unusual but valid)."""
        session, broker, app = setup

        @app.task(name='dual_receiver')
        def dual_receiver(
            *, first_copy: TaskOutcome[int, TaskError],
            second_copy: TaskOutcome[int, TaskError],
        ) -> Result[int, TaskError]:
            match (first_copy, second_copy):
                case (Succeeded(value=first_value), Succeeded(value=second_value)):
                    return Ok(first_value + second_value)
                case _:
                    return Err(TaskError(code='FAIL', message='Failed'))

        task_a = make_simple_task(app, 'same_dep_a')

        node_a = TaskNode(function=task_a, kwargs={'value': 25})
        node_b = TaskNode(
            function=dual_receiver,
            waits_for=[node_a],
            # Same node mapped to two different kwargs
            args_from={'first_copy': node_a, 'second_copy': node_a},
        )

        spec = make_workflow_spec(
            broker=broker, name='same_dep', tasks=[node_a, node_b]
        )

        handle = await start_ok(spec, broker)

        # Complete A
        await finish_task(session, broker, str(handle.workflow_id), 0, Ok(50))

        # Get B's kwargs - should have both pointing to same result
        kwargs = await self._get_task_kwargs(session, str(handle.workflow_id), 1)
        assert 'first_copy' in kwargs
        assert 'second_copy' in kwargs

        # Both should have same data
        first_data = kwargs['first_copy']['inner']
        second_data = kwargs['second_copy']['inner']
        assert first_data['__h_task_result__'] is True
        assert first_data == second_data

    async def test_skipped_dep_injects_upstream_skipped_sentinel(
        self,
        setup: tuple[AsyncSession, PostgresBroker, Horsies],
    ) -> None:
        """SKIPPED dep injects a sentinel failed outcome with UPSTREAM_SKIPPED error."""
        session, broker, app = setup
        task_a = make_failing_task(app, 'skipped_sentinel_a')
        task_b = make_simple_task(app, 'skipped_sentinel_b')
        task_c = make_recovery_task(app, 'skipped_sentinel_c')

        # A -> B -> C (with allow_failed_dependencies=AllowFailed.ALL and args_from)
        # When A fails, B is SKIPPED
        # C should receive UPSTREAM_SKIPPED for B (which is SKIPPED)
        node_a = TaskNode(function=task_a)
        node_b = TaskNode(function=task_b, kwargs={'value': 1}, waits_for=[node_a])
        node_c = TaskNode(
            function=task_c,
            waits_for=[node_b],
            args_from={'input_result': node_b},
            allow_failed_dependencies=AllowFailed.ALL,
        )

        spec = make_workflow_spec(
            broker=broker, name='skipped_sentinel', tasks=[node_a, node_b, node_c]
        )

        handle = await start_ok(spec, broker)

        # Complete A as FAILED
        await finish_task(
            session,
            broker,
            str(handle.workflow_id),
            0,
            Err(TaskError(code='A_FAILED', message='A failed')),
        )

        # B should be SKIPPED now (not allow_failed_dependencies)
        # This triggers C to become READY (allow_failed_dependencies=AllowFailed.ALL)

        # Check C's kwargs contain UPSTREAM_SKIPPED sentinel for B
        kwargs = await self._get_task_kwargs(session, str(handle.workflow_id), 2)
        assert 'input_result' in kwargs
        assert kwargs['input_result']['__h_taskresult_envelope__'] is True

        # Parse the injected result envelope
        injected_data = kwargs['input_result']['inner']
        assert injected_data['__h_task_result__'] is True
        assert injected_data['err'] is not None
        assert injected_data['err']['error_code'] == {'__builtin_task_code__': 'UPSTREAM_SKIPPED'}
        assert injected_data['err']['data']['dependency_index'] == 1  # B's index

    async def test_failed_dep_passes_original_error_not_skipped_sentinel(
        self,
        setup: tuple[AsyncSession, PostgresBroker, Horsies],
    ) -> None:
        """FAILED dep passes its actual error, not UPSTREAM_SKIPPED."""
        session, broker, app = setup
        task_a = make_failing_task(app, 'failed_error_a')
        task_b = make_recovery_task(app, 'failed_error_b')

        # A -> B (with allow_failed_dependencies=AllowFailed.ALL and args_from)
        # A fails, B should receive A's actual error
        node_a = TaskNode(function=task_a)
        node_b = TaskNode(
            function=task_b,
            waits_for=[node_a],
            args_from={'input_result': node_a},
            allow_failed_dependencies=AllowFailed.ALL,
        )

        spec = make_workflow_spec(
            broker=broker, name='failed_error', tasks=[node_a, node_b]
        )

        handle = await start_ok(spec, broker)

        # Complete A as FAILED with specific error
        await finish_task(
            session,
            broker,
            str(handle.workflow_id),
            0,
            Err(TaskError(code='ORIGINAL_ERROR', message='Original failure')),
        )

        # Check B's kwargs contain A's original error (not UPSTREAM_SKIPPED)
        kwargs = await self._get_task_kwargs(session, str(handle.workflow_id), 1)
        assert 'input_result' in kwargs
        assert kwargs['input_result']['__h_taskresult_envelope__'] is True

        # Parse the injected result envelope
        injected_data = kwargs['input_result']['inner']
        assert injected_data['__h_task_result__'] is True
        assert injected_data['err'] is not None
        assert (
            injected_data['err']['error_code'] == 'ORIGINAL_ERROR'
        )  # Original error preserved
        assert injected_data['err']['message'] == 'Original failure'

    async def test_worker_deserializes_args_from_taskresult(
        self,
        setup: tuple[AsyncSession, PostgresBroker, Horsies],
    ) -> None:
        """Worker reconstructs TaskOutcome values from args_from injection."""
        session, broker, app = setup

        @app.task(name='worker_args_from_b')
        def worker_args_from_b(
            *, input_result: TaskOutcome[int, TaskError],
        ) -> Result[int, TaskError]:
            match input_result:
                case Succeeded(value=value):
                    return Ok(value + 5)
                case Failed(error=error):
                    return Err(TaskError(code='UPSTREAM_FAILED', message=error.message))

        task_a = make_simple_task(app, 'worker_args_from_a')
        node_a = TaskNode(function=task_a, kwargs={'value': 5})
        node_b = TaskNode(
            function=worker_args_from_b,
            waits_for=[node_a],
            args_from={'input_result': node_a},
        )

        spec = make_workflow_spec(
            broker=broker, name='worker_args_from', tasks=[node_a, node_b]
        )
        handle = await start_ok(spec, broker)

        # Complete A to enqueue B
        await finish_task(session, broker, str(handle.workflow_id), 0, Ok(10))

        # Fetch task row for B
        task_row_result = await session.execute(
            text("""
                SELECT t.id, t.task_name, t.input
                FROM horsies_tasks t
                JOIN horsies_graph_nodes wt ON t.id = wt.task_id
                WHERE wt.run_id = :wf_id AND wt.node_index = 1
            """),
            {'wf_id': handle.workflow_id},
        )
        task_row = task_row_result.fetchone()
        assert task_row is not None

        task_id, task_name, input_json = task_row
        assert isinstance(task_id, str)
        assert isinstance(task_name, str)
        assert isinstance(input_json, str)

        # Claim the task before running (required by ownership check)
        claimed_at = await self._claim_task(session, task_id, 'test-worker')

        set_current_app(app)
        ok, result_json, worker_failure = wire_of(
            _run_task_entry(
                task_name=task_name,
                input_json=input_json,
                task_id=UUID(task_id),
                master_worker_id='test-worker',
                work=RunTheTask(),
                claimed_at=claimed_at,
                task_loop=TaskLoop(),
                orphan_self_heal=True,
                queue_name='default',
                attempt=1,
                trace=NoTraceCarrier(),
            )
        )
        assert ok is True
        assert worker_failure is None

        task_result = decode_task_result(loads_json(result_json).unwrap(), Any)
        assert task_result == Succeeded(15)

    async def test_worker_deserializes_args_from_into_optional_parameter(
        self,
        setup: tuple[AsyncSession, PostgresBroker, Horsies],
    ) -> None:
        """A quorum node's args_from target is Optional, and still receives it.

        `join='quorum'` requires every args_from target to declare a default,
        and the documented default is `TaskOutcome[..., TaskError] | None = None`
        — a source that never becomes terminal is simply not injected. When the
        source DOES complete, the envelope has to decode against that Optional
        annotation, which is the whole point of the pattern.
        """
        session, broker, app = setup

        @app.task(name='quorum_optional_target')
        def quorum_optional_target(
            *,
            input_result: TaskOutcome[int, TaskError] | None = None,
        ) -> Result[int, TaskError]:
            match input_result:
                case None:
                    return Ok(-1)
                case Succeeded(value=value):
                    return Ok(value + 5)
                case Failed(error=error):
                    return Err(TaskError(code='UPSTREAM_FAILED', message=error.message))

        task_a = make_simple_task(app, 'quorum_optional_a')
        task_b = make_simple_task(app, 'quorum_optional_b')
        node_a = TaskNode(function=task_a, kwargs={'value': 5})
        node_b = TaskNode(function=task_b, kwargs={'value': 7})
        node_c = TaskNode(
            function=quorum_optional_target,
            waits_for=[node_a, node_b],
            args_from={'input_result': node_a},
            join='quorum',
            min_success=1,
        )

        spec = make_workflow_spec(
            broker=broker,
            name='quorum_optional',
            tasks=[node_a, node_b, node_c],
        )
        handle = await start_ok(spec, broker)

        # A completing satisfies the quorum on its own, so C is enqueued with
        # A's result injected.
        await finish_task(
            session, broker, str(handle.workflow_id), 0, Ok(10)
        )

        task_row_result = await session.execute(
            text("""
                SELECT t.id, t.task_name, t.input
                FROM horsies_tasks t
                JOIN horsies_graph_nodes wt ON t.id = wt.task_id
                WHERE wt.run_id = :wf_id AND wt.node_index = 2
            """),
            {'wf_id': handle.workflow_id},
        )
        task_row = task_row_result.fetchone()
        assert task_row is not None

        task_id, task_name, input_json = task_row
        assert isinstance(task_id, str)
        assert isinstance(task_name, str)
        assert isinstance(input_json, str)

        claimed_at = await self._claim_task(session, task_id, 'test-worker')

        set_current_app(app)
        ok, result_json, worker_failure = wire_of(
            _run_task_entry(
                task_name=task_name,
                input_json=input_json,
                task_id=UUID(task_id),
                master_worker_id='test-worker',
                work=RunTheTask(),
                claimed_at=claimed_at,
                task_loop=TaskLoop(),
                orphan_self_heal=True,
                queue_name='default',
                attempt=1,
                trace=NoTraceCarrier(),
            )
        )
        assert ok is True
        assert worker_failure is None

        task_result = decode_task_result(loads_json(result_json).unwrap(), Any)
        # 15, not the -1 sentinel: the envelope decoded rather than being
        # rejected as user data carrying a reserved key.
        assert task_result == Succeeded(15)

    async def test_failed_dep_skips_downstream_no_injection(
        self,
        setup: tuple[AsyncSession, PostgresBroker, Horsies],
    ) -> None:
        """Default allow_failed_dependencies=AllowFailed.NONE: failed dep skips downstream, no injection."""
        session, broker, app = setup
        task_a = make_failing_task(app, 'skip_no_inject_a')
        task_b = make_args_receiver_task(app, 'skip_no_inject_b')

        node_a = TaskNode(function=task_a)
        node_b = TaskNode(
            function=task_b,
            waits_for=[node_a],
            args_from={'input_result': node_a},
            # allow_failed_dependencies defaults to False
        )

        spec = make_workflow_spec(
            broker=broker, name='skip_no_inject', tasks=[node_a, node_b]
        )

        handle = await start_ok(spec, broker)

        # Complete A as FAILED
        await finish_task(
            session,
            broker,
            str(handle.workflow_id),
            0,
            Err(TaskError(code='DEP_FAIL', message='Dep failed')),
        )

        # B should be SKIPPED (not ENQUEUED)
        status_result = await session.execute(
            text("""
                SELECT status, task_id FROM horsies_graph_nodes
                WHERE run_id = :wf_id AND node_index = 1
            """),
            {'wf_id': handle.workflow_id},
        )
        row = status_result.fetchone()
        assert row is not None
        assert row[0] == 'SKIPPED'
        # No task was created (never enqueued)
        assert row[1] is None

    async def test_empty_args_from_no_interference(
        self,
        setup: tuple[AsyncSession, PostgresBroker, Horsies],
    ) -> None:
        """Empty args_from={} does not interfere with static kwargs."""
        session, broker, app = setup

        @app.task(name='empty_args_from_b')
        def static_only(
            *, static_value: int,
        ) -> Result[int, TaskError]:
            return Ok(static_value + 1)

        task_a = make_simple_task(app, 'empty_args_from_a')

        node_a = TaskNode(function=task_a, kwargs={'value': 5})
        node_b = TaskNode(
            function=static_only,
            kwargs={'static_value': 100},
            waits_for=[node_a],
            args_from={},  # Explicitly empty
        )

        spec = make_workflow_spec(
            broker=broker, name='empty_args_from', tasks=[node_a, node_b]
        )

        handle = await start_ok(spec, broker)

        # Complete A
        await finish_task(session, broker, str(handle.workflow_id), 0, Ok(10))

        # B should be enqueued with only static kwargs
        kwargs = await self._get_task_kwargs(session, str(handle.workflow_id), 1)
        assert kwargs.get('static_value') == 100
        # No result envelope markers injected
        for value in kwargs.values():
            if isinstance(value, dict):
                assert '__h_taskresult_envelope__' not in value

    async def test_worker_deserializes_err_taskresult(
        self,
        setup: tuple[AsyncSession, PostgresBroker, Horsies],
    ) -> None:
        """Worker deserializes a failed outcome from args_from injection."""
        session, broker, app = setup

        @app.task(name='worker_err_args_b')
        def worker_err_args_b(
            *, input_result: TaskOutcome[int, TaskError],
        ) -> Result[int, TaskError]:
            match input_result:
                case Failed():
                    return Ok(999)  # Recover with default
                case Succeeded(value=value):
                    return Ok(value)

        task_a = make_failing_task(app, 'worker_err_args_a')
        node_a = TaskNode(function=task_a)
        node_b = TaskNode(
            function=worker_err_args_b,
            waits_for=[node_a],
            args_from={'input_result': node_a},
            allow_failed_dependencies=AllowFailed.ALL,
        )

        spec = make_workflow_spec(
            broker=broker, name='worker_err_args', tasks=[node_a, node_b]
        )
        handle = await start_ok(spec, broker)

        # Complete A as FAILED to enqueue B
        await finish_task(
            session,
            broker,
            str(handle.workflow_id),
            0,
            Err(TaskError(code='WORKER_ERR', message='Worker err test')),
        )

        # Fetch task row for B
        task_row_result = await session.execute(
            text("""
                SELECT t.id, t.task_name, t.input
                FROM horsies_tasks t
                JOIN horsies_graph_nodes wt ON t.id = wt.task_id
                WHERE wt.run_id = :wf_id AND wt.node_index = 1
            """),
            {'wf_id': handle.workflow_id},
        )
        task_row = task_row_result.fetchone()
        assert task_row is not None

        task_id, task_name, input_json = task_row
        assert isinstance(task_id, str)
        assert isinstance(task_name, str)
        assert isinstance(input_json, str)

        claimed_at = await self._claim_task(session, task_id, 'test-worker')

        set_current_app(app)
        ok, result_json, worker_failure = wire_of(
            _run_task_entry(
                task_name=task_name,
                input_json=input_json,
                task_id=UUID(task_id),
                master_worker_id='test-worker',
                work=RunTheTask(),
                claimed_at=claimed_at,
                task_loop=TaskLoop(),
                orphan_self_heal=True,
                queue_name='default',
                attempt=1,
                trace=NoTraceCarrier(),
            )
        )
        assert ok is True
        assert worker_failure is None

        task_result = decode_task_result(loads_json(result_json).unwrap(), Any)
        assert task_result == Succeeded(999)  # Recovery value

    async def test_worker_deserializes_upstream_skipped_sentinel(
        self,
        setup: tuple[AsyncSession, PostgresBroker, Horsies],
    ) -> None:
        """Worker deserializes UPSTREAM_SKIPPED sentinel from skipped dep."""
        session, broker, app = setup

        @app.task(name='worker_skipped_c')
        def worker_skipped_c(
            *, input_result: TaskOutcome[int, TaskError],
        ) -> Result[str, TaskError]:
            match input_result:
                case Failed(error=error):
                    return Ok(error.code)
                case Succeeded():
                    return Ok('not_skipped')

        task_a = make_failing_task(app, 'worker_skipped_a')
        task_b = make_simple_task(app, 'worker_skipped_b')

        # A -> B -> C: A fails, B skipped, C receives UPSTREAM_SKIPPED for B
        node_a = TaskNode(function=task_a)
        node_b = TaskNode(function=task_b, kwargs={'value': 1}, waits_for=[node_a])
        node_c = TaskNode(
            function=worker_skipped_c,
            waits_for=[node_b],
            args_from={'input_result': node_b},
            allow_failed_dependencies=AllowFailed.ALL,
        )

        spec = make_workflow_spec(
            broker=broker,
            name='worker_skipped',
            tasks=[node_a, node_b, node_c],
        )
        handle = await start_ok(spec, broker)

        # Complete A as FAILED → B becomes SKIPPED → C enqueued
        await finish_task(
            session,
            broker,
            str(handle.workflow_id),
            0,
            Err(TaskError(code='A_FAIL', message='A failed')),
        )

        # Fetch task row for C (index 2)
        task_row_result = await session.execute(
            text("""
                SELECT t.id, t.task_name, t.input
                FROM horsies_tasks t
                JOIN horsies_graph_nodes wt ON t.id = wt.task_id
                WHERE wt.run_id = :wf_id AND wt.node_index = 2
            """),
            {'wf_id': handle.workflow_id},
        )
        task_row = task_row_result.fetchone()
        assert task_row is not None

        task_id, task_name, input_json = task_row
        assert isinstance(task_id, str)
        assert isinstance(task_name, str)
        assert isinstance(input_json, str)

        claimed_at = await self._claim_task(session, task_id, 'test-worker')

        set_current_app(app)
        ok, result_json, worker_failure = wire_of(
            _run_task_entry(
                task_name=task_name,
                input_json=input_json,
                task_id=UUID(task_id),
                master_worker_id='test-worker',
                work=RunTheTask(),
                claimed_at=claimed_at,
                task_loop=TaskLoop(),
                orphan_self_heal=True,
                queue_name='default',
                attempt=1,
                trace=NoTraceCarrier(),
            )
        )
        assert ok is True
        assert worker_failure is None

        task_result = decode_task_result(loads_json(result_json).unwrap(), Any)
        assert task_result == Succeeded('UPSTREAM_SKIPPED')

    async def test_partial_args_from_only_mapped_deps_injected(
        self,
        setup: tuple[AsyncSession, PostgresBroker, Horsies],
    ) -> None:
        """Only explicitly mapped deps appear in kwargs; unmapped deps don't leak."""
        session, broker, app = setup
        task_a = make_simple_task(app, 'partial_map_a')
        task_b = make_simple_task(app, 'partial_map_b')

        @app.task(name='partial_map_c')
        def partial_receiver(
            *, from_a: TaskOutcome[int, TaskError],
        ) -> Result[int, TaskError]:
            match from_a:
                case Succeeded(value=value):
                    return Ok(value + 1)
                case Failed(error=error):
                    return Err(TaskError(code='UPSTREAM_FAILED', message=error.message))

        node_a = TaskNode(function=task_a, kwargs={'value': 5})
        node_b = TaskNode(function=task_b, kwargs={'value': 10})
        node_c = TaskNode(
            function=partial_receiver,
            waits_for=[node_a, node_b],
            args_from={'from_a': node_a},  # Only A mapped, not B
        )

        spec = make_workflow_spec(
            broker=broker, name='partial_map', tasks=[node_a, node_b, node_c]
        )

        handle = await start_ok(spec, broker)

        # Complete both roots
        await finish_task(session, broker, str(handle.workflow_id), 0, Ok(100))
        await finish_task(session, broker, str(handle.workflow_id), 1, Ok(200))

        # Check C's kwargs: only 'from_a' injected, nothing from B
        kwargs = await self._get_task_kwargs(session, str(handle.workflow_id), 2)
        assert 'from_a' in kwargs
        assert kwargs['from_a']['__h_taskresult_envelope__'] is True

        # Exactly one result envelope marker in kwargs — B's result not leaked
        taskresult_keys = [
            k for k, v in kwargs.items()
            if isinstance(v, dict) and v.get('__h_taskresult_envelope__')
        ]
        assert taskresult_keys == ['from_a']
