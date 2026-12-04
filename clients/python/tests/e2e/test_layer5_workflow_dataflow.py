"""Layer 5 e2e tests: workflow data flow (args_from, graph_context, SKIPPED/FAILED propagation).

Tests verify:
- args_from wiring and serialization across worker boundaries
- GraphContext.result_for() in real execution
- SKIPPED vs FAILED propagation semantics
- Mixed args_from and graph_context usage

All tests poll the database for the state they wait for.
"""

from __future__ import annotations

import asyncio
from typing import Any, Callable, cast

import pytest

from horsies.core.brokers.postgres import PostgresBroker
from horsies.core.models.outcome import Succeeded, TaskOutcome
from horsies.core.models.tasks import TaskError
from horsies.core.models.workflow import NoGraphOutput

from tests.e2e.helpers.assertions import (
    assert_failed,
    node_outcomes_of,
    read_succeeded,
    start_ok_in_thread,
    succeeded_value,
    unwrap_send,
)
from tests.e2e.helpers.worker import run_worker
from tests.e2e.helpers.workflow import (
    get_workflow_tasks,
    wait_for_workflow_completion,
)
from tests.e2e.tasks import workflows as wf_tasks
from tests.e2e.tasks.basic import healthcheck
from tests.broker_resources_support import current_resources


DEFAULT_INSTANCE = 'tests.e2e.tasks.instance:app'


def _unwrap_task_value(value: TaskOutcome[Any, TaskError] | None) -> Any:
    """Unwrap the Succeeded value of a terminal outcome from workflow output."""
    match value:
        case Succeeded(succeeded_value_of_node):
            return succeeded_value_of_node
        case _:
            return value  # Return a failed or missing outcome as-is for inspection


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


# =============================================================================
# T5.1: args_from single dependency (A → B)
# =============================================================================


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_args_from_single_dependency(broker: PostgresBroker) -> None:
    """T5.1: B receives A's result via args_from and computes correctly."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        # builder_args_from_single: A produces 5, B doubles it to 10
        handle = await start_ok_in_thread(wf_tasks.builder_args_from_single.build())

        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=15.0
        )
        assert status == 'COMPLETED'

        # Get final result
        result = await asyncio.to_thread(handle.get, wait_ms=1000)

        # B should have doubled A's value: 5 * 2 = 10
        assert succeeded_value(result) == NoGraphOutput()
        output = await node_outcomes_of(handle)
        # Terminal task is B at index 1
        for key, value in output.items():
            if 'e2e_wf_double' in key:
                unwrapped = _unwrap_task_value(value)
                assert unwrapped == 10, f'Expected doubled value 10, got {unwrapped}'
                break
        else:
            pytest.fail('Could not find double task result in output')


# =============================================================================
# T5.2: args_from multiple dependencies (A, B → C)
# =============================================================================


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_args_from_multiple_dependencies(broker: PostgresBroker) -> None:
    """T5.2: C receives A and B's results via args_from and sums correctly."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        # builder_args_from_multi: A produces 10, B produces 20, C sums to 30
        handle = await start_ok_in_thread(wf_tasks.builder_args_from_multi.build())

        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=15.0
        )
        assert status == 'COMPLETED'

        result = await asyncio.to_thread(handle.get, wait_ms=1000)

        # C should have summed A and B: 10 + 20 = 30
        assert succeeded_value(result) == NoGraphOutput()
        output = await node_outcomes_of(handle)
        for key, value in output.items():
            if 'e2e_wf_sum_two' in key:
                unwrapped = _unwrap_task_value(value)
                assert unwrapped == 30, f'Expected sum 30, got {unwrapped}'
                break
        else:
            pytest.fail('Could not find sum_two task result in output')


# =============================================================================
# T5.3: graph_context result_for (A → B)
# =============================================================================


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_workflow_ctx_single_dependency(broker: PostgresBroker) -> None:
    """T5.3: B accesses A's result via graph_context.result_for()."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        # builder_ctx_single: A produces 42, B reads it via graph_context
        handle = await start_ok_in_thread(wf_tasks.builder_ctx_single.build())

        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=15.0
        )
        assert status == 'COMPLETED'

        result = await asyncio.to_thread(handle.get, wait_ms=1000)

        # B should have read A's value: 42
        assert succeeded_value(result) == NoGraphOutput()
        output = await node_outcomes_of(handle)
        for key, value in output.items():
            if 'e2e_wf_ctx_reader' in key:
                unwrapped = _unwrap_task_value(value)
                assert unwrapped == 42, f'Expected ctx value 42, got {unwrapped}'
                break
        else:
            pytest.fail('Could not find ctx_reader task result in output')


# =============================================================================
# T5.4: graph_context with multiple deps (A, B → C)
# =============================================================================


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_workflow_ctx_multiple_dependencies(broker: PostgresBroker) -> None:
    """T5.4: C accesses both A and B via graph_context and sums them."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        # builder_ctx_multi: A produces 100, B produces 200, C sums via ctx to 300
        handle = await start_ok_in_thread(wf_tasks.builder_ctx_multi.build())

        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=15.0
        )
        assert status == 'COMPLETED'

        result = await asyncio.to_thread(handle.get, wait_ms=1000)

        # C should have summed A and B via ctx: 100 + 200 = 300
        assert succeeded_value(result) == NoGraphOutput()
        output = await node_outcomes_of(handle)
        for key, value in output.items():
            if 'e2e_wf_ctx_sum' in key:
                unwrapped = _unwrap_task_value(value)
                assert unwrapped == 300, f'Expected ctx sum 300, got {unwrapped}'
                break
        else:
            pytest.fail('Could not find ctx_sum task result in output')


# =============================================================================
# T5.5: FAILED propagation (allow_failed_dependencies=AllowFailed.ALL)
# =============================================================================


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_failed_propagation(broker: PostgresBroker) -> None:
    """T5.5: B runs despite A failure and receives original error."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        # builder_failed_propagation: A fails with DELIBERATE_FAIL, B has allow_failed_dependencies=AllowFailed.ALL
        handle = await start_ok_in_thread(wf_tasks.builder_failed_propagation.build())

        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=15.0
        )
        assert status == 'COMPLETED'

        # Check task statuses
        db_tasks = await get_workflow_tasks(current_resources(broker).session_factory, str(handle.workflow_id))
        assert len(db_tasks) == 2

        # A should be FAILED
        assert (
            db_tasks[0]['status'] == 'FAILED'
        ), f"A should be FAILED, got {db_tasks[0]['status']}"

        # B should be COMPLETED (it ran despite A's failure)
        assert (
            db_tasks[1]['status'] == 'COMPLETED'
        ), f"B should be COMPLETED, got {db_tasks[1]['status']}"

        # Verify B received A's original error (not UPSTREAM_SKIPPED)
        result = await asyncio.to_thread(handle.get, wait_ms=1000)
        assert succeeded_value(result) == NoGraphOutput()
        output = await node_outcomes_of(handle)
        for key, value in output.items():
            if 'e2e_wf_check_upstream_skipped' in key:
                unwrapped = _unwrap_task_value(value)
                assert unwrapped == 'received_error_DELIBERATE_FAIL', (
                    f'B should have received DELIBERATE_FAIL error, got {unwrapped}'
                )
                break
        else:
            pytest.fail('Could not find check_upstream_skipped task result in output')


# =============================================================================
# T5.6: SKIPPED propagation (UPSTREAM_SKIPPED sentinel)
# =============================================================================


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_skipped_propagation(broker: PostgresBroker) -> None:
    """T5.6: C receives UPSTREAM_SKIPPED when B is SKIPPED due to A failure."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        # builder_skipped_propagation: A fails, B is SKIPPED (no allow_failed_dependencies),
        # C has allow_failed_dependencies=AllowFailed.ALL and should see UPSTREAM_SKIPPED for B
        handle = await start_ok_in_thread(wf_tasks.builder_skipped_propagation.build())

        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=15.0
        )
        assert status == 'COMPLETED'

        # Check task statuses
        db_tasks = await get_workflow_tasks(current_resources(broker).session_factory, str(handle.workflow_id))
        assert len(db_tasks) == 3

        # A should be FAILED
        assert (
            db_tasks[0]['status'] == 'FAILED'
        ), f"A should be FAILED, got {db_tasks[0]['status']}"

        # B should be SKIPPED (default allow_failed_dependencies=AllowFailed.NONE)
        assert (
            db_tasks[1]['status'] == 'SKIPPED'
        ), f"B should be SKIPPED, got {db_tasks[1]['status']}"

        # C should be COMPLETED and received UPSTREAM_SKIPPED
        assert (
            db_tasks[2]['status'] == 'COMPLETED'
        ), f"C should be COMPLETED, got {db_tasks[2]['status']}"

        # Verify C's result indicates it received UPSTREAM_SKIPPED
        result = await asyncio.to_thread(handle.get, wait_ms=1000)
        assert succeeded_value(result) == NoGraphOutput()
        output = await node_outcomes_of(handle)
        for key, value in output.items():
            if 'e2e_wf_check_upstream_skipped' in key:
                unwrapped = _unwrap_task_value(value)
                assert (
                    unwrapped == 'received_upstream_skipped'
                ), f'C should have received UPSTREAM_SKIPPED, got {unwrapped}'
                break
        else:
            pytest.fail('Could not find check_upstream_skipped task result in output')


# =============================================================================
# T5.7: Join + ctx deps terminal gating
# =============================================================================


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_join_ctx_gating(broker: PostgresBroker) -> None:
    """T5.7: C waits for B (ctx dep) even though join=any and A completes first."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-2',
        ready_check=_make_ready_check(),
    ):
        # builder_join_ctx_gating: A (100ms), B (300ms), C waits for both with join=any
        # but graph_context_from=[B], so C must wait for B
        handle = await start_ok_in_thread(wf_tasks.builder_join_ctx_gating.build())

        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=15.0
        )
        assert status == 'COMPLETED'

        # Check task statuses
        db_tasks = await get_workflow_tasks(current_resources(broker).session_factory, str(handle.workflow_id))
        assert len(db_tasks) == 3

        # All should be COMPLETED
        for task in db_tasks:
            assert (
                task['status'] == 'COMPLETED'
            ), f"Task should be COMPLETED, got {task['status']}"

        # Assert ctx gating: C must start after B completes (even though join=any)
        _, b_task, c_task = db_tasks
        assert b_task['completed_at'] is not None
        assert c_task['started_at'] is not None
        assert (
            c_task['started_at'] > b_task['completed_at']
        ), 'C should start only after ctx dep B is terminal'

        # Verify C actually received B's result value via ctx
        result = await asyncio.to_thread(handle.get, wait_ms=1000)
        assert succeeded_value(result) == NoGraphOutput()
        output = await node_outcomes_of(handle)
        for key, value in output.items():
            if 'e2e_wf_ctx_reader_str' in key:
                unwrapped = _unwrap_task_value(value)
                assert unwrapped == 'completed_B', (
                    f"C should have read B's result 'completed_B', got {unwrapped}"
                )
                break
        else:
            pytest.fail('Could not find ctx_reader_str task result in output')


# =============================================================================
# T5.8: Complex fan-out with mixed args_from and ctx
# =============================================================================


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_mixed_args_from_and_ctx(broker: PostgresBroker) -> None:
    """T5.8: D receives data from both args_from (B) and graph_context (C)."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-2',
        ready_check=_make_ready_check(),
    ):
        # builder_mixed_dataflow: A produces 7, B doubles (14), C produces 3
        # D receives B via args_from and C via graph_context
        handle = await start_ok_in_thread(wf_tasks.builder_mixed_dataflow.build())

        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=15.0
        )
        assert status == 'COMPLETED'

        result = await asyncio.to_thread(handle.get, wait_ms=1000)

        # D should return {"from_args": 14, "from_ctx": 3}
        assert succeeded_value(result) == NoGraphOutput()
        output = await node_outcomes_of(handle)
        for key, value in output.items():
            if 'e2e_wf_mixed_reader' in key:
                unwrapped = _unwrap_task_value(value)
                assert isinstance(
                    unwrapped, dict
                ), f'Expected dict, got {type(unwrapped)}'
                value_dict = cast(dict[str, Any], unwrapped)
                assert (
                    value_dict.get('from_args') == 14
                ), f"Expected from_args=14 (7*2), got {value_dict.get('from_args')}"
                assert (
                    value_dict.get('from_ctx') == 3
                ), f"Expected from_ctx=3, got {value_dict.get('from_ctx')}"
                break
        else:
            pytest.fail('Could not find mixed_reader task result in output')


# =============================================================================
# T5.9: Transitive args_from chain (A → B → C)
# =============================================================================


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_args_from_transitive_chain(broker: PostgresBroker) -> None:
    """T5.9: args_from result survives 2-hop serialization: A→B(double)→C(double)."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        # A produces 3, B doubles to 6, C doubles to 12
        handle = await start_ok_in_thread(wf_tasks.builder_args_from_chain.build())

        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=15.0,
        )
        assert status == 'COMPLETED'

        result = await asyncio.to_thread(handle.get, wait_ms=1000)

        # C should have doubled B's doubled value: 3 * 2 * 2 = 12
        assert succeeded_value(result) == NoGraphOutput()
        output = await node_outcomes_of(handle)
        for key, value in output.items():
            if 'e2e_wf_double_chain' in key:
                unwrapped = _unwrap_task_value(value)
                assert unwrapped == 12, f'Expected 3*2*2=12, got {unwrapped}'
                break
        else:
            pytest.fail('Could not find double_chain task result in output')


# =============================================================================
# T5.10: Failed dep with args_from skips downstream, workflow FAILED
# =============================================================================


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_args_from_failed_dep_skips_and_fails_workflow(
    broker: PostgresBroker,
) -> None:
    """T5.10: A fails, B (allow_failed_dependencies=AllowFailed.NONE) is SKIPPED, workflow FAILED."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        handle = await start_ok_in_thread(wf_tasks.builder_args_from_fail_workflow.build())

        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=15.0,
        )
        assert status == 'FAILED'

        # Verify task statuses
        db_tasks = await get_workflow_tasks(current_resources(broker).session_factory, str(handle.workflow_id))
        assert len(db_tasks) == 2

        assert (
            db_tasks[0]['status'] == 'FAILED'
        ), f"A should be FAILED, got {db_tasks[0]['status']}"
        assert (
            db_tasks[1]['status'] == 'SKIPPED'
        ), f"B should be SKIPPED, got {db_tasks[1]['status']}"

        # handle.get() should surface the failure error code
        result = await asyncio.to_thread(handle.get, wait_ms=1000)
        assert_failed(result, 'DATAFLOW_FAIL')


# =============================================================================
# T5.11: args_from with dict result (serialization round-trip)
# =============================================================================


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_args_from_dict_serialization(broker: PostgresBroker) -> None:
    """T5.11: Nested dict survives serialization through args_from injection."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        handle = await start_ok_in_thread(wf_tasks.builder_args_from_dict.build())

        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=15.0,
        )
        assert status == 'COMPLETED'

        result = await asyncio.to_thread(handle.get, wait_ms=1000)

        assert succeeded_value(result) == NoGraphOutput()

        output = await node_outcomes_of(handle)
        for key, value in output.items():
            if 'e2e_wf_receive_dict' in key:
                unwrapped = _unwrap_task_value(value)
                assert isinstance(
                    unwrapped, dict,
                ), f'Expected dict, got {type(unwrapped)}'
                value_dict = cast(dict[str, Any], unwrapped)
                assert value_dict.get('key') == 'test_value', (
                    f"Expected key='test_value', got {value_dict.get('key')}"
                )
                assert value_dict.get('count') == 42, (
                    f"Expected count=42, got {value_dict.get('count')}"
                )
                assert value_dict.get('nested') == {'inner': True}, (
                    f"Expected nested={{'inner': True}}, got {value_dict.get('nested')}"
                )
                break
        else:
            pytest.fail('Could not find receive_dict task result in output')


# =============================================================================
# T5.12: Same node via both args_from and graph_context (dual injection)
# =============================================================================


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_dual_injection_same_node(broker: PostgresBroker) -> None:
    """T5.12: B reads A via both args_from and graph_context without interference."""
    with run_worker(
        DEFAULT_INSTANCE,
        profile='isolated-1',
        ready_check=_make_ready_check(),
    ):
        handle = await start_ok_in_thread(wf_tasks.builder_dual_injection.build())

        status = await wait_for_workflow_completion(
            current_resources(broker).session_factory, str(handle.workflow_id), timeout_s=15.0,
        )
        assert status == 'COMPLETED'

        result = await asyncio.to_thread(handle.get, wait_ms=1000)

        # Both paths should deliver the same value (77)
        assert succeeded_value(result) == NoGraphOutput()
        output = await node_outcomes_of(handle)
        for key, value in output.items():
            if 'e2e_wf_dual_reader' in key:
                unwrapped = _unwrap_task_value(value)
                assert isinstance(
                    unwrapped, dict,
                ), f'Expected dict, got {type(unwrapped)}'
                value_dict = cast(dict[str, Any], unwrapped)
                assert value_dict.get('from_args') == 77, (
                    f"Expected from_args=77, got {value_dict.get('from_args')}"
                )
                assert value_dict.get('from_ctx') == 77, (
                    f"Expected from_ctx=77, got {value_dict.get('from_ctx')}"
                )
                break
        else:
            pytest.fail('Could not find dual_reader task result in output')
