"""Layer 6 e2e tests: workflow advanced semantics.

Tests verify:
- Join=quorum with ctx gating
- Pause/resume workflow semantics
- Success policy evaluation
- Recovery preserves results
- Workflow task retries
- A draining node of a cancelled workflow ends after a worker crash

All tests poll the database for the state they wait for.
"""

from __future__ import annotations

import asyncio
from datetime import datetime
from pathlib import Path
from typing import Any, Awaitable, Callable
from uuid import UUID

import pytest

from horsies.core.brokers.postgres import PostgresBroker

from horsies.core.types.result import is_ok
from tests.e2e.helpers.assertions import (
    assert_failed,
    assert_succeeded,
    read_succeeded,
    start_ok_in_thread,
    succeeded_value,
    unwrap_send,
)
from tests.e2e.helpers.db import uuid_of_column, wait_for_status
from tests.e2e.helpers.worker import run_worker
from tests.e2e.helpers.workflow import (
    get_workflow_tasks,
    wait_for_workflow_completion,
    get_workflow_status,
)
from tests.e2e.tasks import workflows as wf_tasks
from tests.e2e.tasks.basic import healthcheck
from tests.broker_resources_support import current_resources
from tests.graph_builders import build_graph
from tests.workflow_recovery_support import workflow_recovery_pass


DEFAULT_INSTANCE = 'tests.e2e.tasks.instance:app'


def _make_ready_check() -> Callable[[], bool]:
    """Create a ready check that sends healthcheck task."""
    from horsies.core.task_decorator import TaskHandle

    handle: TaskHandle[str] | None = None

    def _check() -> bool:
        nonlocal handle
        if handle is None:
            handle = unwrap_send(healthcheck.send())
        return read_succeeded(handle.get(wait_ms=2000))

    return _check


async def _wait_until(
    predicate: Callable[[], Awaitable[bool]],
    *,
    timeout_s: float = 5.0,
    poll_interval: float = 0.05,
) -> bool:
    """Poll an async predicate until true or timeout."""
    deadline = asyncio.get_event_loop().time() + timeout_s
    while asyncio.get_event_loop().time() < deadline:
        if await predicate():
            return True
        await asyncio.sleep(poll_interval)
    return await predicate()


# =============================================================================
# T6.2: Join=quorum with ctx gating
# =============================================================================


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_quorum_ctx_gating(broker: PostgresBroker) -> None:
    """T6.2: D waits for ctx dep (C) even when quorum (2) is satisfied by A,B."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-3',
        ready_check=_make_ready_check(),
    ):
        # builder_quorum_ctx_gating: A(100ms), B(150ms), C(300ms) -> D
        # D has join=quorum, min_success=2, graph_context_from=[C]
        # A and B complete first (satisfying quorum), but D must wait for C
        handle = await start_ok_in_thread(wf_tasks.builder_quorum_ctx_gating.build())

        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=15.0
        )
        assert status == 'COMPLETED'

        db_tasks = await get_workflow_tasks(current_resources(broker).session_factory, str(handle.workflow_id))
        assert len(db_tasks) == 4

        # All tasks should be COMPLETED
        for task in db_tasks:
            assert (
                task['status'] == 'COMPLETED'
            ), f"Task {task['task_name']} should be COMPLETED, got {task['status']}"

        # Verify D ran after C (checking completed_at timestamps)
        c_completed = db_tasks[2]['completed_at']
        d_completed = db_tasks[3]['completed_at']
        assert c_completed is not None
        assert d_completed is not None
        assert d_completed >= c_completed, 'D should complete after or when C completes'


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_quorum_impossible_skips(broker: PostgresBroker) -> None:
    """T6.2b: D is SKIPPED when quorum min_success=3 is unreachable (2 of 3 deps fail)."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        handle = await start_ok_in_thread(wf_tasks.builder_quorum_impossible.build())

        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=15.0
        )
        assert status == 'FAILED'

        db_tasks = await get_workflow_tasks(current_resources(broker).session_factory, str(handle.workflow_id))
        assert len(db_tasks) == 4

        assert db_tasks[0]['status'] == 'FAILED', f"A should be FAILED, got {db_tasks[0]['status']}"
        assert db_tasks[1]['status'] == 'FAILED', f"B should be FAILED, got {db_tasks[1]['status']}"
        assert db_tasks[2]['status'] == 'COMPLETED', f"C should be COMPLETED, got {db_tasks[2]['status']}"
        assert db_tasks[3]['status'] == 'SKIPPED', f"D should be SKIPPED (quorum impossible), got {db_tasks[3]['status']}"


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_join_any_all_deps_fail_skips(broker: PostgresBroker) -> None:
    """T6.2c: C is SKIPPED when join=any but all deps fail."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        handle = await start_ok_in_thread(wf_tasks.builder_join_any_all_fail.build())

        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=15.0
        )
        assert status == 'FAILED'

        db_tasks = await get_workflow_tasks(current_resources(broker).session_factory, str(handle.workflow_id))
        assert len(db_tasks) == 3

        assert db_tasks[0]['status'] == 'FAILED', f"A should be FAILED, got {db_tasks[0]['status']}"
        assert db_tasks[1]['status'] == 'FAILED', f"B should be FAILED, got {db_tasks[1]['status']}"
        assert db_tasks[2]['status'] == 'SKIPPED', f"C should be SKIPPED (no dep succeeded), got {db_tasks[2]['status']}"


# =============================================================================
# T6.4-T6.5: Pause/Resume semantics
# =============================================================================


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_pause_blocks_ready_transitions(broker: PostgresBroker) -> None:
    """T6.4: Pausing workflow prevents READY tasks from being enqueued."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        # builder_pausable: A(100ms) -> B(200ms) -> C(200ms) -> D(100ms)
        handle = await start_ok_in_thread(wf_tasks.builder_pausable.build())

        async def _ready_to_pause() -> bool:
            db_tasks = await get_workflow_tasks(current_resources(broker).session_factory, str(handle.workflow_id))
            if len(db_tasks) < 4:
                return False
            # Pause after A completes while workflow is still in progress.
            return db_tasks[0]['status'] == 'COMPLETED' and db_tasks[3]['status'] == 'PENDING'

        ready_to_pause = await _wait_until(_ready_to_pause, timeout_s=5.0)
        assert ready_to_pause, 'Workflow did not reach expected pause point in time'

        # Pause the workflow
        pause_r = await asyncio.to_thread(handle.pause)
        assert is_ok(pause_r), f'pause should succeed: {pause_r}'
        paused = pause_r.ok_value
        assert paused is True, 'Workflow should be pausable'

        # Verify workflow is PAUSED
        wf_status = await get_workflow_status(
            current_resources(broker).session_factory, str(handle.workflow_id)
        )
        assert wf_status == 'PAUSED', f'Workflow should be PAUSED, got {wf_status}'

        # Ensure workflow remains PAUSED for an observation window.
        observe_deadline = asyncio.get_event_loop().time() + 1.0
        while asyncio.get_event_loop().time() < observe_deadline:
            wf_status = await get_workflow_status(
                current_resources(broker).session_factory, str(handle.workflow_id)
            )
            assert wf_status == 'PAUSED', 'Workflow should remain PAUSED'
            await asyncio.sleep(0.1)


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_resume_continues_workflow(broker: PostgresBroker) -> None:
    """T6.5: Resuming paused workflow allows it to complete."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        # builder_pausable: A -> B -> C -> D
        handle = await start_ok_in_thread(wf_tasks.builder_pausable.build())

        async def _ready_to_pause() -> bool:
            db_tasks = await get_workflow_tasks(current_resources(broker).session_factory, str(handle.workflow_id))
            if len(db_tasks) < 4:
                return False
            return db_tasks[0]['status'] == 'COMPLETED' and db_tasks[3]['status'] == 'PENDING'

        ready_to_pause = await _wait_until(_ready_to_pause, timeout_s=5.0)
        assert ready_to_pause, 'Workflow did not reach expected pause point in time'

        pause_r = await asyncio.to_thread(handle.pause)
        assert is_ok(pause_r), f'pause should succeed: {pause_r}'
        paused = pause_r.ok_value
        assert paused is True

        # Verify PAUSED
        wf_status = await get_workflow_status(
            current_resources(broker).session_factory, str(handle.workflow_id)
        )
        assert wf_status == 'PAUSED'

        # Resume the workflow
        resume_r = await asyncio.to_thread(handle.resume)
        assert is_ok(resume_r), f'resume should succeed: {resume_r}'
        resumed = resume_r.ok_value
        assert resumed is True, 'Workflow should be resumable'

        # Verify workflow leaves PAUSED after resume.
        # Fast workers may complete the remaining DAG before this read, so COMPLETED
        # is also valid here.
        wf_status = await get_workflow_status(
            current_resources(broker).session_factory, str(handle.workflow_id)
        )
        assert (
            wf_status in ('ACTIVE', 'COMPLETED')
        ), f'Workflow should leave PAUSED after resume, got {wf_status}'

        # Wait for completion
        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=15.0
        )
        assert (
            status == 'COMPLETED'
        ), f'Workflow should complete after resume, got {status}'


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_pause_then_cancel(broker: PostgresBroker) -> None:
    """T6.4b: Paused workflow can be cancelled; remaining tasks become SKIPPED."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        handle = await start_ok_in_thread(wf_tasks.builder_pausable.build())

        async def _ready_to_pause() -> bool:
            db_tasks = await get_workflow_tasks(current_resources(broker).session_factory, str(handle.workflow_id))
            if len(db_tasks) < 4:
                return False
            return db_tasks[0]['status'] == 'COMPLETED' and db_tasks[3]['status'] == 'PENDING'

        ready_to_pause = await _wait_until(_ready_to_pause, timeout_s=5.0)
        assert ready_to_pause, 'Workflow did not reach expected pause point in time'

        pause_r = await asyncio.to_thread(handle.pause)
        assert is_ok(pause_r), f'pause should succeed: {pause_r}'
        paused = pause_r.ok_value
        assert paused is True

        wf_status = await get_workflow_status(current_resources(broker).session_factory, str(handle.workflow_id))
        assert wf_status == 'PAUSED'

        cancel_r = await asyncio.to_thread(handle.cancel)
        assert is_ok(cancel_r), f'cancel should succeed: {cancel_r}'

        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=15.0
        )
        assert status == 'CANCELLED'

        db_tasks = await get_workflow_tasks(current_resources(broker).session_factory, str(handle.workflow_id))
        # At least D should be SKIPPED (it was PENDING at pause time)
        d_status = db_tasks[3]['status']
        assert d_status == 'SKIPPED', f"D should be SKIPPED after cancel, got {d_status}"


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_pause_idempotent(broker: PostgresBroker) -> None:
    """T6.4c: Second pause() on already-paused workflow returns False."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        handle = await start_ok_in_thread(wf_tasks.builder_pausable.build())

        async def _ready_to_pause() -> bool:
            db_tasks = await get_workflow_tasks(current_resources(broker).session_factory, str(handle.workflow_id))
            if len(db_tasks) < 4:
                return False
            return db_tasks[0]['status'] == 'COMPLETED' and db_tasks[3]['status'] == 'PENDING'

        ready_to_pause = await _wait_until(_ready_to_pause, timeout_s=5.0)
        assert ready_to_pause, 'Workflow did not reach expected pause point in time'

        first_pause_r = await asyncio.to_thread(handle.pause)
        assert is_ok(first_pause_r), f'first pause should succeed: {first_pause_r}'
        first_pause = first_pause_r.ok_value
        assert first_pause is True

        second_pause_r = await asyncio.to_thread(handle.pause)
        assert is_ok(second_pause_r), f'second pause should succeed: {second_pause_r}'
        second_pause = second_pause_r.ok_value
        assert second_pause is False, 'Second pause() should return False (already paused)'


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_resume_on_running_noop(broker: PostgresBroker) -> None:
    """T6.5b: resume() on a RUNNING workflow returns False (no-op)."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        handle = await start_ok_in_thread(wf_tasks.builder_pausable.build())

        # Wait briefly to ensure workflow is ACTIVE
        async def _is_running() -> bool:
            wf_status = await get_workflow_status(
                current_resources(broker).session_factory, str(handle.workflow_id)
            )
            return wf_status == 'ACTIVE'

        is_running = await _wait_until(_is_running, timeout_s=5.0)
        assert is_running, 'Workflow should be RUNNING'

        resume_r = await asyncio.to_thread(handle.resume)
        assert is_ok(resume_r), f'resume should succeed: {resume_r}'
        resumed = resume_r.ok_value
        assert resumed is False, 'resume() on RUNNING workflow should return False'


# =============================================================================
# T6.6: Success policy satisfied
# =============================================================================


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_success_policy_satisfied(broker: PostgresBroker) -> None:
    """T6.6: Workflow COMPLETED when success policy case is satisfied."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        # builder_success_policy_satisfied: A required, B optional (B fails)
        # Workflow should COMPLETE because A succeeds
        handle = await start_ok_in_thread(wf_tasks.builder_success_policy_satisfied.build())

        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=15.0
        )
        assert (
            status == 'COMPLETED'
        ), f'Workflow should COMPLETE with satisfied success policy, got {status}'

        db_tasks = await get_workflow_tasks(current_resources(broker).session_factory, str(handle.workflow_id))
        assert len(db_tasks) == 2

        # A should be COMPLETED
        assert db_tasks[0]['status'] == 'COMPLETED'

        # B should be FAILED (but workflow still succeeds because B is optional)
        assert db_tasks[1]['status'] == 'FAILED'


# =============================================================================
# T6.7: Success policy not met
# =============================================================================


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_success_policy_not_met(broker: PostgresBroker) -> None:
    """T6.7: Workflow FAILED when no success policy case is satisfied."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        # builder_success_policy_not_met: A and B required, B fails
        # Workflow should FAIL because B is required and fails
        handle = await start_ok_in_thread(wf_tasks.builder_success_policy_not_met.build())

        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=15.0
        )
        assert (
            status == 'FAILED'
        ), f'Workflow should FAIL when success policy not met, got {status}'

        db_tasks = await get_workflow_tasks(current_resources(broker).session_factory, str(handle.workflow_id))
        assert len(db_tasks) == 2

        # A should be COMPLETED
        assert db_tasks[0]['status'] == 'COMPLETED'

        # B should be FAILED
        assert db_tasks[1]['status'] == 'FAILED'


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_success_policy_not_met_error_content(broker: PostgresBroker) -> None:
    """T6.7b: handle.get() returns error with failed task's error code when policy not met."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        handle = await start_ok_in_thread(wf_tasks.builder_success_policy_not_met.build())

        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=15.0
        )
        assert status == 'FAILED'

        result = await asyncio.to_thread(handle.get, wait_ms=1000)
        assert_failed(result, expected_code='REQUIRED_FAIL')


# =============================================================================
# T6.8: Multiple success cases
# =============================================================================


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_success_policy_multiple_cases(broker: PostgresBroker) -> None:
    """T6.8: Workflow COMPLETED when any success case is satisfied."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        # builder_success_policy_multi: case1 requires A (fails), case2 requires B (succeeds)
        # Workflow should COMPLETE because case2 is satisfied
        handle = await start_ok_in_thread(wf_tasks.builder_success_policy_multi.build())

        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=15.0
        )
        assert (
            status == 'COMPLETED'
        ), f'Workflow should COMPLETE when any success case passes, got {status}'

        db_tasks = await get_workflow_tasks(current_resources(broker).session_factory, str(handle.workflow_id))
        assert len(db_tasks) == 2

        # A should be FAILED (case1 fails)
        assert db_tasks[0]['status'] == 'FAILED'

        # B should be COMPLETED (case2 satisfied)
        assert db_tasks[1]['status'] == 'COMPLETED'


# =============================================================================
# T6.9: Recovery preserves results
# =============================================================================


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_recovery_preserves_results(broker: PostgresBroker) -> None:
    """T6.9: Recovery finalizes stuck workflows with correct results/errors."""
    from sqlalchemy import text

    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        # Start a workflow and let it complete normally
        handle = await start_ok_in_thread(wf_tasks.builder_linear.build())

        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=15.0
        )
        assert status == 'COMPLETED'

        # Get the original result to ensure it completed properly
        result = await asyncio.to_thread(handle.get, wait_ms=1000)
        _ = succeeded_value(result)  # Verify result is accessible

        # Now simulate a "stuck" workflow by artificially setting status back to RUNNING
        # but keeping all tasks terminal
        async with current_resources(broker).session_factory() as session:
            await session.execute(
                text("""
                    UPDATE horsies_runs
                    SET status = 'ACTIVE', completed_at = NULL
                    WHERE id = :wf_id
                """),
                {'wf_id': handle.workflow_id},
            )
            await session.commit()

        # Run recovery
        report = await workflow_recovery_pass(broker)
        assert report.recovered >= 1, 'Should recover at least one workflow'

        # Verify workflow is back to COMPLETED
        wf_status = await get_workflow_status(
            current_resources(broker).session_factory, str(handle.workflow_id)
        )
        assert (
            wf_status == 'COMPLETED'
        ), f'Recovered workflow should be COMPLETED, got {wf_status}'


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_recovery_preserves_failed_state(broker: PostgresBroker) -> None:
    """T6.9b: Recovery re-finalizes a failed workflow stuck in RUNNING."""
    from sqlalchemy import text

    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        # Start a workflow that fails (A ok → B fail → C skipped)
        handle = await start_ok_in_thread(wf_tasks.builder_linear_fail_mid.build())

        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=15.0
        )
        assert status == 'FAILED'

        # Simulate stuck state: set workflow back to RUNNING
        async with current_resources(broker).session_factory() as session:
            await session.execute(
                text("""
                    UPDATE horsies_runs
                    SET status = 'ACTIVE', completed_at = NULL
                    WHERE id = :wf_id
                """),
                {'wf_id': handle.workflow_id},
            )
            await session.commit()

        # Verify it's ACTIVE now
        wf_status = await get_workflow_status(
            current_resources(broker).session_factory, str(handle.workflow_id)
        )
        assert wf_status == 'ACTIVE'

        # Run recovery
        report = await workflow_recovery_pass(broker)
        assert report.recovered >= 1, 'Should recover at least one workflow'

        # Verify workflow is back to FAILED (not COMPLETED)
        wf_status = await get_workflow_status(
            current_resources(broker).session_factory, str(handle.workflow_id)
        )
        assert wf_status == 'FAILED', f'Recovered workflow should be FAILED, got {wf_status}'


# =============================================================================
# T6.10: Workflow task retries
# =============================================================================


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_workflow_task_retries(broker: PostgresBroker, tmp_path: Path) -> None:
    """T6.10: Workflow task respects retry policy and eventually succeeds."""
    from horsies.core.models.workflow import TaskNode
    from tests.e2e.tasks.workflows import retry_then_ok_task

    # Create a counter file for tracking retry attempts
    counter_file = tmp_path / 'retry_counter.txt'

    # Create dynamic spec with counter file
    node_retry = TaskNode(
        function=retry_then_ok_task,
        kwargs={'counter_file': str(counter_file), 'succeed_on_attempt': 2},
    )

    from tests.e2e.tasks.instance import app

    spec_retry = build_graph(app, 'e2e_retry_test', nodes=[node_retry])

    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        handle = await start_ok_in_thread(spec_retry)

        # Allow time for retries (retry policy uses 1s base exponential)
        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=30.0
        )
        assert (
            status == 'COMPLETED'
        ), f'Workflow should complete after retries, got {status}'

        # Verify the task completed with success
        result = await asyncio.to_thread(handle.get, wait_ms=1000)
        assert_succeeded(result)

        # Verify attempts were made
        assert counter_file.exists(), 'Counter file should exist'
        with open(counter_file) as f:
            final_attempt = int(f.read().strip())
        assert (
            final_attempt >= 2
        ), f'Should have at least 2 attempts, got {final_attempt}'


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_workflow_task_retries_exhausted(
    broker: PostgresBroker, tmp_path: Path,
) -> None:
    """T6.10b: Workflow FAILS when task exhausts all retries."""
    from horsies.core.models.workflow import TaskNode
    from tests.e2e.tasks.workflows import retry_then_ok_task
    from tests.e2e.tasks.instance import app

    counter_file = tmp_path / 'retry_exhausted_counter.txt'

    # succeed_on_attempt=10 but max_retries=3 → 4 attempts total, never succeeds
    node_retry = TaskNode(
        function=retry_then_ok_task,
        kwargs={'counter_file': str(counter_file), 'succeed_on_attempt': 10},
    )

    spec_retry_fail = build_graph(app, 'e2e_retry_exhausted', nodes=[node_retry])

    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        handle = await start_ok_in_thread(spec_retry_fail)

        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=60.0
        )
        assert status == 'FAILED', f'Workflow should FAIL after exhausting retries, got {status}'

        # Verify attempts were made (initial + 3 retries = 4)
        assert counter_file.exists(), 'Counter file should exist'
        with open(counter_file) as f:
            final_attempt = int(f.read().strip())
        assert final_attempt == 4, f'Should have exactly 4 attempts (1 initial + 3 retries), got {final_attempt}'

        db_tasks = await get_workflow_tasks(current_resources(broker).session_factory, str(handle.workflow_id))
        assert len(db_tasks) == 1
        assert db_tasks[0]['status'] == 'FAILED', f"Task should be FAILED, got {db_tasks[0]['status']}"


# =============================================================================
# T6.11: on_error=PAUSE semantics
# =============================================================================


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_on_error_pause_stops_workflow(broker: PostgresBroker) -> None:
    """T6.11a: Workflow auto-pauses when task fails with on_error=PAUSE."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        handle = await start_ok_in_thread(wf_tasks.builder_on_error_pause.build())

        # Wait for workflow to reach PAUSED state (not terminal)
        async def _is_paused() -> bool:
            wf_status = await get_workflow_status(
                current_resources(broker).session_factory, str(handle.workflow_id)
            )
            return wf_status == 'PAUSED'

        paused = await _wait_until(_is_paused, timeout_s=15.0)
        assert paused, 'Workflow should auto-pause after task failure'

        db_tasks = await get_workflow_tasks(current_resources(broker).session_factory, str(handle.workflow_id))
        assert len(db_tasks) == 3

        assert db_tasks[0]['status'] == 'COMPLETED', f"A should be COMPLETED, got {db_tasks[0]['status']}"
        assert db_tasks[1]['status'] == 'FAILED', f"B should be FAILED, got {db_tasks[1]['status']}"
        assert db_tasks[2]['status'] == 'PENDING', f"C should still be PENDING (paused before enqueue), got {db_tasks[2]['status']}"

        # handle.get() should return RUN_PAUSED error
        result = await asyncio.to_thread(handle.get, wait_ms=1000)
        assert_failed(result, expected_code='RUN_PAUSED')


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_on_error_pause_resume_completes(broker: PostgresBroker) -> None:
    """T6.11b: Resume after auto-pause finalizes workflow (C stays SKIPPED since B failed)."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        handle = await start_ok_in_thread(wf_tasks.builder_on_error_pause.build())

        # Wait for auto-pause
        async def _is_paused() -> bool:
            wf_status = await get_workflow_status(
                current_resources(broker).session_factory, str(handle.workflow_id)
            )
            return wf_status == 'PAUSED'

        paused = await _wait_until(_is_paused, timeout_s=15.0)
        assert paused, 'Workflow should auto-pause after task failure'

        # Resume the workflow
        resume_r = await asyncio.to_thread(handle.resume)
        assert is_ok(resume_r), f'resume should succeed: {resume_r}'
        resumed = resume_r.ok_value
        assert resumed is True, 'Workflow should be resumable after auto-pause'

        # Wait for terminal state
        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=15.0
        )
        assert status == 'FAILED', f'Workflow should FAIL (B failed), got {status}'

        db_tasks = await get_workflow_tasks(current_resources(broker).session_factory, str(handle.workflow_id))
        assert db_tasks[0]['status'] == 'COMPLETED', f"A should be COMPLETED, got {db_tasks[0]['status']}"
        assert db_tasks[1]['status'] == 'FAILED', f"B should be FAILED, got {db_tasks[1]['status']}"
        # C depends on B which failed, so C should be SKIPPED
        assert db_tasks[2]['status'] == 'SKIPPED', f"C should be SKIPPED (B failed), got {db_tasks[2]['status']}"


# =============================================================================
# T6.9c: Workflow recovery after worker crash (full chain)
# =============================================================================

RECOVERY_INSTANCE = 'tests.e2e.tasks.instance_recovery:app'


def _make_recovery_ready_check() -> Callable[[], bool]:
    """Ready check for the recovery app instance."""
    from horsies.core.task_decorator import TaskHandle
    from tests.e2e.tasks import instance_recovery

    handle: TaskHandle[str] | None = None

    def _check() -> bool:
        nonlocal handle
        if handle is None:
            handle = unwrap_send(instance_recovery.healthcheck.send())
        return read_succeeded(handle.get(wait_ms=2000))

    return _check


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_workflow_recovers_after_worker_crash(
    recovery_broker: PostgresBroker,
) -> None:
    """T6.9c: Workflow with in-flight tasks recovers after worker crash.

    DAG: A(50ms) -> B(50ms) -> C(60s) -> E(50ms, recovery queue) -> F(50ms, recovery queue)
                            -> D(60s) -/

    E has allow_failed_dependencies=AllowFailed.ALL so it runs after C,D are marked FAILED.
    E and F are on "recovery" queue (max_concurrency=1) — sequential execution.

    Kill worker after A,B complete and C,D are RUNNING.
    Restart worker. Recovery chain:
        reaper marks C,D FAILED (WORKER_CRASHED)
        -> recover_stuck_workflows resolves wt mismatch
        -> E runs (allow_failed_dependencies=AllowFailed.ALL) on recovery queue
        -> F runs after E on recovery queue
        -> workflow finalizes as FAILED (C,D failed despite E,F succeeding)
    """
    import json
    import os
    import signal

    from sqlalchemy import text as sa_text
    from tests.e2e.tasks import instance_recovery

    with run_worker(
        RECOVERY_INSTANCE,
        profile='isolated-2',
        ready_check=_make_recovery_ready_check(),
    ) as worker_proc:
        handle = await start_ok_in_thread(instance_recovery.recovery_crash_builder.build())

        # Wait until A (idx 0) and B (idx 1) are COMPLETED in workflow_tasks
        async def _ab_completed() -> bool:
            tasks = await get_workflow_tasks(
                current_resources(recovery_broker).session_factory, str(handle.workflow_id),
            )
            if len(tasks) < 6:
                return False
            return (
                tasks[0]['status'] == 'COMPLETED'
                and tasks[1]['status'] == 'COMPLETED'
            )

        reached = await _wait_until(_ab_completed, timeout_s=15.0)
        assert reached, 'A and B should complete before crash'

        # Get underlying task_ids for C (idx 2) and D (idx 3)
        async with current_resources(recovery_broker).session_factory() as session:
            result = await session.execute(
                sa_text("""
                    SELECT node_index, task_id FROM horsies_graph_nodes
                    WHERE run_id = :wf_id AND node_index IN (2, 3)
                    ORDER BY node_index
                """),
                {'wf_id': handle.workflow_id},
            )
            rows = result.fetchall()
            assert len(rows) == 2, f'Expected 2 rows for C,D, got {len(rows)}'
            raw_task_id_c = rows[0][1]
            raw_task_id_d = rows[1][1]

        assert raw_task_id_c is not None, 'C should have been enqueued (task_id set)'
        assert raw_task_id_d is not None, 'D should have been enqueued (task_id set)'
        task_id_c = uuid_of_column(
            raw_task_id_c, column='horsies_graph_nodes.task_id',
        )
        task_id_d = uuid_of_column(
            raw_task_id_d, column='horsies_graph_nodes.task_id',
        )

        # Wait until both underlying tasks are actually RUNNING
        await wait_for_status(
            current_resources(recovery_broker).session_factory, task_id_c, 'RUNNING', timeout_s=15.0,
        )
        await wait_for_status(
            current_resources(recovery_broker).session_factory, task_id_d, 'RUNNING', timeout_s=15.0,
        )

        # Kill the entire worker process group
        os.killpg(worker_proc.pid, signal.SIGKILL)
        worker_proc.wait(timeout=5.0)

    # Start a new worker — its reaper detects stale tasks and recovery kicks in.
    # E and F will be picked up on the "recovery" queue after C,D are resolved.
    with run_worker(
        RECOVERY_INSTANCE,
        profile='isolated-2',
        ready_check=_make_recovery_ready_check(),
    ):
        status = await wait_for_workflow_completion(
            current_resources(recovery_broker).session_factory, str(handle.workflow_id),
            timeout_s=instance_recovery.CRASH_RECOVERY_WAIT_S,
        )

    # -- Assertions --

    assert status == 'FAILED', f'Workflow should be FAILED, got {status}'

    db_tasks = await get_workflow_tasks(
        current_resources(recovery_broker).session_factory, str(handle.workflow_id),
    )
    assert len(db_tasks) == 6, f'Expected 6 workflow tasks, got {len(db_tasks)}'

    # A, B: preserved — completed before crash
    assert db_tasks[0]['status'] == 'COMPLETED', (
        f"A should be COMPLETED, got {db_tasks[0]['status']}"
    )
    assert db_tasks[1]['status'] == 'COMPLETED', (
        f"B should be COMPLETED, got {db_tasks[1]['status']}"
    )

    # C, D: marked FAILED by recovery (in-flight when killed)
    assert db_tasks[2]['status'] == 'FAILED', (
        f"C should be FAILED, got {db_tasks[2]['status']}"
    )
    assert db_tasks[3]['status'] == 'FAILED', (
        f"D should be FAILED, got {db_tasks[3]['status']}"
    )

    # E: COMPLETED — ran after recovery (allow_failed_dependencies=AllowFailed.ALL, recovery queue)
    assert db_tasks[4]['status'] == 'COMPLETED', (
        f"E should be COMPLETED, got {db_tasks[4]['status']}"
    )

    # F: COMPLETED — ran after E on recovery queue (max_concurrency=1)
    assert db_tasks[5]['status'] == 'COMPLETED', (
        f"F should be COMPLETED, got {db_tasks[5]['status']}"
    )

    # Verify WORKER_CRASHED error code on crashed task C
    async with current_resources(recovery_broker).session_factory() as session:
        result = await session.execute(
            sa_text("""
                SELECT result FROM itest_task_rows WHERE id = CAST(:id AS uuid)
            """),
            {'id': str(task_id_c)},
        )
        row = result.fetchone()
        assert row is not None and row[0] is not None, 'C task should have a result'
        result_data = json.loads(row[0])
        error_code = result_data.get('err', {}).get('error_code', '')
        assert error_code == {'__builtin_task_code__': 'WORKER_CRASHED'}, (
            f"C should have WORKER_CRASHED error, got {error_code}"
        )

    # Verify E and F ran on the "recovery" queue
    async with current_resources(recovery_broker).session_factory() as session:
        result = await session.execute(
            sa_text("""
                SELECT wt.node_index, t.queue_name
                FROM horsies_graph_nodes wt
                JOIN itest_task_rows t ON t.id = wt.task_id
                WHERE wt.run_id = :wf_id AND wt.node_index IN (4, 5)
                ORDER BY wt.node_index
            """),
            {'wf_id': handle.workflow_id},
        )
        queue_rows = result.fetchall()
        assert len(queue_rows) == 2, f'Expected 2 queue rows for E,F, got {len(queue_rows)}'
        assert queue_rows[0][1] == 'recovery', (
            f"E should be on 'recovery' queue, got {queue_rows[0][1]}"
        )
        assert queue_rows[1][1] == 'recovery', (
            f"F should be on 'recovery' queue, got {queue_rows[1][1]}"
        )


# =============================================================================
# workflow-cancel/crash-while-draining: a draining node ends after a crash
# =============================================================================

DRAIN_SETTLE_WAIT_S = 10.0
"""Time from the cancel of a draining node's retry to the node's ``SKIPPED``:
one reaper pass (``CHECK_INTERVAL_MS`` of the recovery instance, 1 s), plus the
polling margin."""

_WORKFLOW_CANCEL_KINDS = frozenset(
    {'RUN_CANCEL_CLAIM', 'RUN_CANCEL_CLAIM_BATCH', 'RUN_CANCEL_SWEEP'},
)
_TERMINAL_NODE_STATUSES = frozenset({'COMPLETED', 'FAILED', 'SKIPPED'})


async def _node_task_id(broker: PostgresBroker, workflow_id: str) -> UUID:
    """The task of node 0 of ``workflow_id``, once the node has one."""
    from sqlalchemy import text as sa_text

    found: list[UUID] = []

    async def _has_task() -> bool:
        async with current_resources(broker).session_factory() as session:
            result = await session.execute(
                sa_text("""
                    SELECT task_id FROM horsies_graph_nodes
                    WHERE run_id = :wf_id AND node_index = 0 AND task_id IS NOT NULL
                """),
                {'wf_id': workflow_id},
            )
            row = result.fetchone()
        if row is None:
            return False
        found.append(uuid_of_column(row[0], column='horsies_graph_nodes.task_id'))
        return True

    assert await _wait_until(_has_task, timeout_s=15.0), f'node 0 of {workflow_id} has no task'
    return found[0]


async def _history_end(broker: PostgresBroker, task_id: UUID) -> tuple[str, datetime] | None:
    """The terminalization kind and terminal time of the task's history row."""
    from sqlalchemy import text as sa_text

    async with current_resources(broker).session_factory() as session:
        result = await session.execute(
            sa_text("""
                SELECT terminalization_kind, terminal_at FROM horsies_task_history
                WHERE task_id = CAST(:id AS uuid)
            """),
            {'id': str(task_id)},
        )
        row = result.fetchone()
    match row:
        case None:
            return None
        case _:
            return (str(row[0]), row[1])


async def _node_0(broker: PostgresBroker, workflow_id: str) -> dict[str, Any]:
    tasks = await get_workflow_tasks(current_resources(broker).session_factory, workflow_id)
    return tasks[0]


async def _assert_workflow_settled(broker: PostgresBroker, workflow_id: str) -> None:
    """Shared invariant 4 for one workflow: the workflow is terminal, every
    node is terminal, and no phase-2 record or recovery failure row
    remains."""
    from sqlalchemy import text as sa_text

    status = await get_workflow_status(current_resources(broker).session_factory, workflow_id)
    assert status == 'CANCELLED', f'{workflow_id}: {status}'
    nodes = await get_workflow_tasks(current_resources(broker).session_factory, workflow_id)
    assert nodes, f'{workflow_id} has no node'
    for workflow_node in nodes:
        assert workflow_node['status'] in _TERMINAL_NODE_STATUSES, f'{workflow_id}: {workflow_node}'
    async with current_resources(broker).session_factory() as session:
        result = await session.execute(
            sa_text("""
                SELECT
                    (SELECT count(*) FROM horsies_run_phase2_pending WHERE run_id = :wf_id),
                    (SELECT count(*) FROM horsies_run_recovery_failures WHERE run_id = :wf_id)
            """),
            {'wf_id': workflow_id},
        )
        row = result.fetchone()
    assert row is not None
    assert (row[0], row[1]) == (0, 0), f'{workflow_id}: phase-2 records and recovery failures {row}'


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_draining_node_of_a_cancelled_workflow_ends_after_a_worker_crash(
    recovery_broker: PostgresBroker,
) -> None:
    """workflow-cancel/crash-while-draining: the worker is killed while the
    one node of a cancelled workflow runs.

    - Crash retried (``WORKER_CRASHED`` in ``retry_for``): stale recovery
      retries the task, the claim of the retry cancels it with a
      workflow-cancel kind, and the reaper's workflow recovery writes the node
      ``SKIPPED`` at the task's terminal time within one pass.
    - Default crash rule: the crash ends the task ``FAILED``, and phase-2
      recovery writes the node ``FAILED``.

    Both workflows end with every node terminal (shared invariant 4).
    """
    import os
    import signal

    from tests.e2e.tasks import instance_recovery

    with run_worker(
        RECOVERY_INSTANCE,
        profile='isolated-2',
        ready_check=_make_recovery_ready_check(),
    ) as worker_proc:
        retried = await start_ok_in_thread(instance_recovery.drain_retried_builder.build())
        default = await start_ok_in_thread(instance_recovery.drain_default_builder.build())
        retried_id = str(retried.workflow_id)
        default_id = str(default.workflow_id)
        retried_task = await _node_task_id(recovery_broker, retried_id)
        default_task = await _node_task_id(recovery_broker, default_id)
        for task_id in (retried_task, default_task):
            await wait_for_status(
                current_resources(recovery_broker).session_factory, task_id, 'RUNNING', timeout_s=15.0,
            )
        for handle in (retried, default):
            cancel_r = await asyncio.to_thread(handle.cancel)
            assert is_ok(cancel_r), f'cancel should succeed: {cancel_r}'
        for workflow_id in (retried_id, default_id):
            status = await get_workflow_status(current_resources(recovery_broker).session_factory, workflow_id)
            assert status == 'CANCELLED', f'{workflow_id}: {status}'
            draining = await _node_0(recovery_broker, workflow_id)
            assert draining['status'] == 'RUNNING', f'{workflow_id}: {draining}'

        os.killpg(worker_proc.pid, signal.SIGKILL)
        worker_proc.wait(timeout=5.0)

    with run_worker(
        RECOVERY_INSTANCE,
        profile='isolated-2',
        ready_check=_make_recovery_ready_check(),
    ):
        async def _retry_cancelled() -> bool:
            end = await _history_end(recovery_broker, retried_task)
            return end is not None and end[0] in _WORKFLOW_CANCEL_KINDS

        assert await _wait_until(
            _retry_cancelled, timeout_s=instance_recovery.CRASH_RECOVERY_WAIT_S,
        ), 'the retry of the draining node was not cancelled'

        async def _retried_node_skipped() -> bool:
            return (await _node_0(recovery_broker, retried_id))['status'] == 'SKIPPED'

        assert await _wait_until(
            _retried_node_skipped, timeout_s=DRAIN_SETTLE_WAIT_S,
        ), 'the draining node was not SKIPPED within one reaper pass of the cancel of its retry'

        async def _default_node_failed() -> bool:
            return (await _node_0(recovery_broker, default_id))['status'] == 'FAILED'

        assert await _wait_until(
            _default_node_failed, timeout_s=instance_recovery.CRASH_RECOVERY_WAIT_S,
        ), 'the draining node with the default crash rule did not end FAILED'

    retried_end = await _history_end(recovery_broker, retried_task)
    assert retried_end is not None
    retried_node = await _node_0(recovery_broker, retried_id)
    assert retried_node['completed_at'] == retried_end[1], (retried_node, retried_end)
    default_end = await _history_end(recovery_broker, default_task)
    assert default_end is not None and default_end[0] == 'FAIL_STALE', default_end
    for workflow_id in (retried_id, default_id):
        await _assert_workflow_settled(recovery_broker, workflow_id)
