"""Workflow task definitions for e2e tests (Layer 4-6).

Each graph is a module-level graph workflow builder, so that the worker
process registers the same builders as the test process. A task that reads a
node of its own graph by key uses the node id constant that the builder also
sets on the node.
"""

from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone
from typing import Annotated, Literal, TypeAlias

from pydantic import BaseModel, Field

from horsies.core.codec.json_value import JsonValue
from horsies import AllowFailed
from horsies.core.models.outcome import Failed, Succeeded, TaskOutcome
from horsies.core.models.tasks import ChildRunFailure, TaskError
from horsies.core.types.result import Err, Ok, Result
from horsies.core.models.workflow import (
    GraphWorkflowSpec,
    NodeKey,
    NoGraphOutput,
    SuccessCase,
    SuccessPolicy,
    TaskNode,
)

from tests.e2e.tasks.instance import app


CTX_SINGLE_SOURCE_ID = 'e2e_ctx_single_source'
CTX_MULTI_SOURCE_A_ID = 'e2e_ctx_multi_source_a'
CTX_MULTI_SOURCE_B_ID = 'e2e_ctx_multi_source_b'
DUAL_SOURCE_ID = 'e2e_dual_source'
SUB_SUCCESS_CTX_CHILD_ID = 'e2e_sub_success_ctx_child'
SUB_FAILURE_PROBE_CHILD_ID = 'e2e_sub_failure_probe_child'
"""Node ids that a task reads from its graph context."""

SUB_SUCCESS_CHILD_ID = 'e2e_sub_success_child'
SUB_FAILURE_CHILD_ID = 'e2e_sub_failure_child'
SUB_OUTPUTLESS_OK_ID = 'e2e_sub_outputless_ok'
SUB_OUTPUTLESS_FAIL_CHILD_ID = 'e2e_sub_outputless_fail_child'
SUB_PARALLEL_OK_CHILD_ID = 'e2e_sub_parallel_ok_child'
SUB_PARALLEL_FAIL_CHILD_ID = 'e2e_sub_parallel_fail_child'
SUB_FAILED_INPUT_SOURCE_ID = 'e2e_sub_failed_input_source'
SUB_FAILED_INPUT_CHILD_ID = 'e2e_sub_failed_input_child'
"""Node ids that a test reads from the results of a run."""


# =============================================================================
# Task Definitions
# =============================================================================


@app.task(name='e2e_wf_step')
def step_task(*, step: str) -> Result[str, TaskError]:
    """Simple workflow step that returns the step name."""
    # Minimum 50ms execution to ensure distinguishable timestamps
    time.sleep(0.05)
    return Ok(f'completed_{step}')


@app.task(name='e2e_wf_slow_step')
def slow_step_task(*, step: str, delay_ms: int = 500) -> Result[str, TaskError]:
    """Workflow step with configurable delay for timing tests."""
    time.sleep(delay_ms / 1000)
    return Ok(f'completed_{step}')


@app.task(name='e2e_wf_final_result')
def final_result_task() -> Result[dict[str, JsonValue], TaskError]:
    """Task returning a dict result for output task tests."""
    time.sleep(0.05)
    return Ok({'final': 'result', 'count': 42})


@app.task(name='e2e_wf_fail')
def fail_task(*, error_code: str) -> Result[int, TaskError]:
    """Always fails with the specified error code."""
    time.sleep(0.05)
    return Err(
        TaskError(code=error_code, message=f'Failed: {error_code}')
    )


# =============================================================================
# L4.1: Linear Chain (A → B → C)
# =============================================================================

@app.graph_workflow_builder('e2e_linear')
def builder_linear() -> GraphWorkflowSpec[NoGraphOutput]:
    node_linear_a = TaskNode(function=step_task, kwargs={"step": 'A'})
    node_linear_b = TaskNode(function=step_task, kwargs={"step": 'B'}, waits_for=[node_linear_a])
    node_linear_c = TaskNode(function=step_task, kwargs={"step": 'C'}, waits_for=[node_linear_b])
    return app.graph_workflow(
        nodes=[node_linear_a, node_linear_b, node_linear_c],
    )


# =============================================================================
# L4.2: Fan-Out (root → B, C, D)
# =============================================================================

@app.graph_workflow_builder('e2e_fanout')
def builder_fanout() -> GraphWorkflowSpec[NoGraphOutput]:
    node_fanout_root = TaskNode(function=step_task, kwargs={"step": 'root'})
    node_fanout_b = TaskNode(
        function=slow_step_task, kwargs={"step": 'B', 'delay_ms': 500},
        waits_for=[node_fanout_root],
    )
    node_fanout_c = TaskNode(
        function=slow_step_task, kwargs={"step": 'C', 'delay_ms': 500},
        waits_for=[node_fanout_root],
    )
    node_fanout_d = TaskNode(
        function=slow_step_task, kwargs={"step": 'D', 'delay_ms': 500},
        waits_for=[node_fanout_root],
    )
    return app.graph_workflow(
        nodes=[node_fanout_root, node_fanout_b, node_fanout_c, node_fanout_d],
    )


# =============================================================================
# L4.3: Fan-In (A, B, C → AGG)
# =============================================================================

@app.graph_workflow_builder('e2e_fanin')
def builder_fanin() -> GraphWorkflowSpec[NoGraphOutput]:
    node_fanin_a = TaskNode(function=slow_step_task, kwargs={"step": 'A', 'delay_ms': 200})
    node_fanin_b = TaskNode(function=slow_step_task, kwargs={"step": 'B', 'delay_ms': 400})
    node_fanin_c = TaskNode(function=slow_step_task, kwargs={"step": 'C', 'delay_ms': 600})
    node_fanin_agg = TaskNode(
        function=step_task, kwargs={"step": 'AGG'}, waits_for=[node_fanin_a, node_fanin_b, node_fanin_c]
    )
    return app.graph_workflow(
        nodes=[node_fanin_a, node_fanin_b, node_fanin_c, node_fanin_agg],
    )


# =============================================================================
# Repro: Wide Fan-In Join (many roots -> one barrier)
# =============================================================================


@app.task(name='e2e_wf_join_barrier')
def join_barrier_task() -> Result[None, TaskError]:
    """Small barrier task used to detect duplicate/orphan join enqueues."""
    time.sleep(0.05)
    return Ok(None)


@app.graph_workflow_builder('e2e_wide_fanin_join')
def builder_wide_fanin_join() -> GraphWorkflowSpec[None]:
    node_wide_fanin_sources = [
        TaskNode(
            function=slow_step_task,
            kwargs={'step': f'wide_{idx}', 'delay_ms': 250},
            node_id=f'wide_source_{idx}',
        )
        for idx in range(16)
    ]
    node_wide_fanin_join = TaskNode(
        function=join_barrier_task,
        waits_for=node_wide_fanin_sources,
        node_id='wide_join_barrier',
    )
    return app.graph_workflow(
        nodes=[*node_wide_fanin_sources, node_wide_fanin_join],
        output=node_wide_fanin_join,
    )


# =============================================================================
# L4.4: Diamond (A → B, C → D)
# =============================================================================

@app.graph_workflow_builder('e2e_diamond')
def builder_diamond() -> GraphWorkflowSpec[NoGraphOutput]:
    node_diamond_a = TaskNode(function=step_task, kwargs={"step": 'A'})
    node_diamond_b = TaskNode(
        function=slow_step_task, kwargs={"step": 'B', 'delay_ms': 200},
        waits_for=[node_diamond_a],
    )
    node_diamond_c = TaskNode(
        function=slow_step_task, kwargs={"step": 'C', 'delay_ms': 400},
        waits_for=[node_diamond_a],
    )
    node_diamond_d = TaskNode(
        function=step_task, kwargs={"step": 'D'}, waits_for=[node_diamond_b, node_diamond_c]
    )
    return app.graph_workflow(
        nodes=[node_diamond_a, node_diamond_b, node_diamond_c, node_diamond_d],
    )


# =============================================================================
# L4.5: Complex DAG
#
#     A
#    /|\
#   B C D
#   |X|
#   E F
#    \|
#     G
# =============================================================================

@app.graph_workflow_builder('e2e_complex_dag')
def builder_complex() -> GraphWorkflowSpec[NoGraphOutput]:
    node_complex_a = TaskNode(function=step_task, kwargs={"step": 'A'})
    node_complex_b = TaskNode(function=step_task, kwargs={"step": 'B'}, waits_for=[node_complex_a])
    node_complex_c = TaskNode(function=step_task, kwargs={"step": 'C'}, waits_for=[node_complex_a])
    node_complex_d = TaskNode(function=step_task, kwargs={"step": 'D'}, waits_for=[node_complex_a])
    node_complex_e = TaskNode(
        function=step_task, kwargs={"step": 'E'}, waits_for=[node_complex_b, node_complex_c]
    )
    node_complex_f = TaskNode(
        function=step_task, kwargs={"step": 'F'}, waits_for=[node_complex_c, node_complex_d]
    )
    node_complex_g = TaskNode(
        function=step_task, kwargs={"step": 'G'}, waits_for=[node_complex_e, node_complex_f]
    )
    return app.graph_workflow(
        nodes=[
            node_complex_a,
            node_complex_b,
            node_complex_c,
            node_complex_d,
            node_complex_e,
            node_complex_f,
            node_complex_g,
        ],
    )


# =============================================================================
# L4.6: Output Task (explicit output vs default terminal results)
# =============================================================================

@app.graph_workflow_builder('e2e_output')
def builder_output() -> GraphWorkflowSpec[dict[str, JsonValue]]:
    node_output_step1 = TaskNode(function=step_task, kwargs={"step": 'step1'})
    node_output_step2 = TaskNode(
        function=step_task, kwargs={"step": 'step2'}, waits_for=[node_output_step1]
    )
    node_output_final = TaskNode(function=final_result_task, waits_for=[node_output_step2])
    return app.graph_workflow(
        nodes=[node_output_step1, node_output_step2, node_output_final],
        output=node_output_final,
    )


# =============================================================================
# L4.8: Single-Node Workflow (boundary)
# =============================================================================

@app.graph_workflow_builder('e2e_single_node')
def builder_single_node() -> GraphWorkflowSpec[NoGraphOutput]:
    node_single = TaskNode(function=step_task, kwargs={"step": 'ONLY'})
    return app.graph_workflow(
        nodes=[node_single],
    )


# =============================================================================
# L4.9: Linear Failure Cascade (A → B(fail) → C(skipped))
# =============================================================================

@app.graph_workflow_builder('e2e_linear_fail_mid')
def builder_linear_fail_mid() -> GraphWorkflowSpec[NoGraphOutput]:
    node_lfm_a = TaskNode(function=step_task, kwargs={"step": 'A'})
    node_lfm_b = TaskNode(function=fail_task, kwargs={"error_code": 'MID_FAIL'}, waits_for=[node_lfm_a])
    node_lfm_c = TaskNode(function=step_task, kwargs={"step": 'C'}, waits_for=[node_lfm_b])
    return app.graph_workflow(
        nodes=[node_lfm_a, node_lfm_b, node_lfm_c],
    )


# =============================================================================
# L4.10: Fan-Out with One Failing Branch (root → B(fail), C, D)
# =============================================================================

@app.graph_workflow_builder('e2e_fanout_one_fail')
def builder_fanout_one_fail() -> GraphWorkflowSpec[NoGraphOutput]:
    node_fof_root = TaskNode(function=step_task, kwargs={"step": 'root'})
    node_fof_b = TaskNode(
        function=fail_task, kwargs={"error_code": 'BRANCH_FAIL'}, waits_for=[node_fof_root],
    )
    node_fof_c = TaskNode(
        function=slow_step_task, kwargs={"step": 'C', 'delay_ms': 300},
        waits_for=[node_fof_root],
    )
    node_fof_d = TaskNode(
        function=slow_step_task, kwargs={"step": 'D', 'delay_ms': 300},
        waits_for=[node_fof_root],
    )
    return app.graph_workflow(
        nodes=[node_fof_root, node_fof_b, node_fof_c, node_fof_d],
    )


# =============================================================================
# L4.11: Fan-In with Failing Dep (A(fail), B, C → AGG(skipped))
# =============================================================================

@app.graph_workflow_builder('e2e_fanin_one_fail')
def builder_fanin_one_fail() -> GraphWorkflowSpec[NoGraphOutput]:
    node_fif_a = TaskNode(function=fail_task, kwargs={"error_code": 'FI_FAIL'})
    node_fif_b = TaskNode(function=slow_step_task, kwargs={"step": 'B', 'delay_ms': 200})
    node_fif_c = TaskNode(function=slow_step_task, kwargs={"step": 'C', 'delay_ms': 200})
    node_fif_agg = TaskNode(
        function=step_task, kwargs={"step": 'AGG'},
        waits_for=[node_fif_a, node_fif_b, node_fif_c],
    )
    return app.graph_workflow(
        nodes=[node_fif_a, node_fif_b, node_fif_c, node_fif_agg],
    )


# =============================================================================
# L4.12-13: Slow Linear (cancellation + timeout tests)
# =============================================================================

@app.graph_workflow_builder('e2e_slow_linear')
def builder_slow_linear() -> GraphWorkflowSpec[NoGraphOutput]:
    node_slow_a = TaskNode(function=slow_step_task, kwargs={"step": 'A', 'delay_ms': 200})
    node_slow_b = TaskNode(
        function=slow_step_task, kwargs={"step": 'B', 'delay_ms': 1000},
        waits_for=[node_slow_a],
    )
    node_slow_c = TaskNode(
        function=slow_step_task, kwargs={"step": 'C', 'delay_ms': 1000},
        waits_for=[node_slow_b],
    )
    return app.graph_workflow(
        nodes=[node_slow_a, node_slow_b, node_slow_c],
    )


# =============================================================================
# L4.7: Task Expiry (good_until)
# =============================================================================
# Note: These specs are created dynamically in tests since good_until
# requires absolute timestamps calculated at test runtime.
# See test_layer4_workflow_structure.py for test_workflow_task_expires_before_claim


# =============================================================================
# L5: Workflow Data Flow Tasks
# =============================================================================

from horsies.core.models.workflow import GraphContext


@app.task(name='e2e_wf_produce_int')
def produce_int_task(*, value: int) -> Result[int, TaskError]:
    """Produces an integer value."""
    time.sleep(0.05)
    return Ok(value)


@app.task(name='e2e_wf_double')
def double_task(*, input_result: TaskOutcome[int, TaskError]) -> Result[int, TaskError]:
    """Doubles the input value from args_from injection."""
    time.sleep(0.05)
    match input_result:
        case Succeeded(value):
            return Ok(value * 2)
        case Failed(error):
            return Err(error)


@app.task(name='e2e_wf_sum_two')
def sum_two_task(
    *, first: TaskOutcome[int, TaskError],
    second: TaskOutcome[int, TaskError],
) -> Result[int, TaskError]:
    """Sums two values from args_from injection."""
    time.sleep(0.05)
    match first:
        case Failed(error):
            return Err(error)
        case Succeeded(first_value):
            pass
    match second:
        case Failed(error):
            return Err(error)
        case Succeeded(second_value):
            return Ok(first_value + second_value)


@app.task(name='e2e_wf_fail_with')
def fail_with_task(*, error_code: str) -> Result[int, TaskError]:
    """Returns an error with the specified code."""
    time.sleep(0.05)
    return Err(
        TaskError(code=error_code, message=f'Failed with {error_code}')
    )


@app.task(name='e2e_wf_ctx_reader')
def ctx_reader_task(
    *, graph_context: GraphContext | None = None,
) -> Result[int, TaskError]:
    """Reads integer value from workflow context."""
    time.sleep(0.05)
    if graph_context is None:
        return Err(
            TaskError(code='NO_CTX', message='GraphContext not provided')
        )
    match graph_context.result_for(NodeKey[int](CTX_SINGLE_SOURCE_ID)):
        case Succeeded(value):
            return Ok(value)
        case Failed(error):
            return Err(error)


@app.task(name='e2e_wf_ctx_reader_str')
def ctx_reader_str_task(
    *, graph_context: GraphContext | None = None,
) -> Result[str, TaskError]:
    """Reads string value from workflow context."""
    time.sleep(0.05)
    if graph_context is None:
        return Err(
            TaskError(code='NO_CTX', message='GraphContext not provided')
        )
    for node_id in graph_context._results_by_id:
        match graph_context._results_by_id[node_id]:
            case Succeeded(value):
                return Ok(str(value))
            case Failed(error):
                return Err(error)
    return Err(
        TaskError(code='NO_RESULT', message='No results in context')
    )


@app.task(name='e2e_wf_ctx_sum')
def ctx_sum_task(
    *, graph_context: GraphContext | None = None,
) -> Result[int, TaskError]:
    """Sums all integer results from workflow context."""
    time.sleep(0.05)
    if graph_context is None:
        return Err(
            TaskError(code='NO_CTX', message='GraphContext not provided')
        )
    first = graph_context.result_for(NodeKey[int](CTX_MULTI_SOURCE_A_ID))
    second = graph_context.result_for(NodeKey[int](CTX_MULTI_SOURCE_B_ID))
    match first:
        case Failed(error):
            return Err(error)
        case Succeeded(first_value):
            pass
    match second:
        case Failed(error):
            return Err(error)
        case Succeeded(second_value):
            return Ok(first_value + second_value)


@app.task(name='e2e_wf_check_upstream_skipped')
def check_upstream_skipped_task(
    *, input_result: TaskOutcome[int, TaskError],
) -> Result[str, TaskError]:
    """Checks if input is UPSTREAM_SKIPPED error."""
    time.sleep(0.05)
    match input_result:
        case Failed(error) if error.code == 'UPSTREAM_SKIPPED':
            return Ok('received_upstream_skipped')
        case Failed(error):
            return Ok(f'received_error_{error.code}')
        case Succeeded(value):
            return Ok(f'received_value_{value}')


@app.task(name='e2e_wf_passthrough')
def passthrough_task(*, value: int) -> Result[int, TaskError]:
    """Simple passthrough that returns the input value."""
    time.sleep(0.05)
    return Ok(value)


@app.task(name='e2e_wf_mixed_reader')
def mixed_reader_task(
    *, from_args: TaskOutcome[int, TaskError],
    graph_context: GraphContext | None = None,
) -> Result[dict[str, int], TaskError]:
    """Reads from both args_from and graph_context."""
    time.sleep(0.05)
    result: dict[str, int] = {}

    # Get value from args_from
    match from_args:
        case Failed(error):
            return Err(error)
        case Succeeded(value):
            result['from_args'] = value

    # Get value from graph_context
    if graph_context is None:
        return Err(
            TaskError(code='NO_CTX', message='GraphContext not provided')
        )

    for node_id in graph_context._results_by_id:
        match graph_context._results_by_id[node_id]:
            case Succeeded(value):
                result['from_ctx'] = value
                break
            case Failed():
                pass

    return Ok(result)


@app.task(name='e2e_wf_produce_dict')
def produce_dict_task(*, value: str) -> Result[dict[str, JsonValue], TaskError]:
    """Produces a dict with nested structure."""
    time.sleep(0.05)
    return Ok({'key': value, 'count': 42, 'nested': {'inner': True}})


@app.task(name='e2e_wf_receive_dict')
def receive_dict_task(
    *, input_result: TaskOutcome[dict[str, JsonValue], TaskError],
) -> Result[dict[str, JsonValue], TaskError]:
    """Receives dict via args_from and returns it unchanged."""
    time.sleep(0.05)
    match input_result:
        case Succeeded(value):
            return Ok(value)
        case Failed(error):
            return Err(error)


@app.task(name='e2e_wf_dual_reader')
def dual_reader_task(
    *, from_args: TaskOutcome[int, TaskError],
    graph_context: GraphContext | None = None,
) -> Result[dict[str, int], TaskError]:
    """Reads same node's result via both args_from and graph_context."""
    time.sleep(0.05)
    match from_args:
        case Failed(error):
            return Err(error)
        case Succeeded(args_value):
            pass

    if graph_context is None:
        return Err(
            TaskError(code='NO_CTX', message='GraphContext not provided'),
        )
    match graph_context.result_for(NodeKey[int](DUAL_SOURCE_ID)):
        case Failed(error):
            return Err(error)
        case Succeeded(ctx_value):
            return Ok({'from_args': args_value, 'from_ctx': ctx_value})


# =============================================================================
# L5.1: args_from single dependency (A → B)
# =============================================================================

@app.graph_workflow_builder('e2e_args_from_single')
def builder_args_from_single() -> GraphWorkflowSpec[NoGraphOutput]:
    node_df_a = TaskNode(function=produce_int_task, kwargs={"value": 5})
    node_df_b = TaskNode(
        function=double_task,
        node_id='e2e_wf_double',
        waits_for=[node_df_a],
        args_from={'input_result': node_df_a},
    )
    return app.graph_workflow(
        nodes=[node_df_a, node_df_b],
    )


# =============================================================================
# L5.2: args_from multiple dependencies (A, B → C)
# =============================================================================

@app.graph_workflow_builder('e2e_args_from_multi')
def builder_args_from_multi() -> GraphWorkflowSpec[NoGraphOutput]:
    node_df_multi_a = TaskNode(function=produce_int_task, kwargs={"value": 10})
    node_df_multi_b = TaskNode(function=produce_int_task, kwargs={"value": 20})
    node_df_multi_c = TaskNode(
        function=sum_two_task,
        node_id='e2e_wf_sum_two',
        waits_for=[node_df_multi_a, node_df_multi_b],
        args_from={'first': node_df_multi_a, 'second': node_df_multi_b},
    )
    return app.graph_workflow(
        nodes=[node_df_multi_a, node_df_multi_b, node_df_multi_c],
    )


# =============================================================================
# L5.3: graph_context result_for (A → B)
# =============================================================================

@app.graph_workflow_builder('e2e_ctx_single')
def builder_ctx_single() -> GraphWorkflowSpec[NoGraphOutput]:
    node_ctx_a = TaskNode(
        function=produce_int_task,
        node_id=CTX_SINGLE_SOURCE_ID,
        kwargs={"value": 42},
    )
    node_ctx_b = TaskNode(
        function=ctx_reader_task,
        node_id='e2e_wf_ctx_reader',
        waits_for=[node_ctx_a],
        graph_context_from=[node_ctx_a],
    )
    return app.graph_workflow(
        nodes=[node_ctx_a, node_ctx_b],
    )


# =============================================================================
# L5.4: graph_context with multiple deps (A, B → C)
# =============================================================================

@app.graph_workflow_builder('e2e_ctx_multi')
def builder_ctx_multi() -> GraphWorkflowSpec[NoGraphOutput]:
    node_ctx_multi_a = TaskNode(
        function=produce_int_task,
        node_id=CTX_MULTI_SOURCE_A_ID,
        kwargs={"value": 100},
    )
    node_ctx_multi_b = TaskNode(
        function=produce_int_task,
        node_id=CTX_MULTI_SOURCE_B_ID,
        kwargs={"value": 200},
    )
    node_ctx_multi_c = TaskNode(
        function=ctx_sum_task,
        node_id='e2e_wf_ctx_sum',
        waits_for=[node_ctx_multi_a, node_ctx_multi_b],
        graph_context_from=[node_ctx_multi_a, node_ctx_multi_b],
    )
    return app.graph_workflow(
        nodes=[node_ctx_multi_a, node_ctx_multi_b, node_ctx_multi_c],
    )


# =============================================================================
# L5.5: FAILED propagation (A fails → B with allow_failed_dependencies)
# =============================================================================

@app.graph_workflow_builder('e2e_failed_propagation')
def builder_failed_propagation() -> GraphWorkflowSpec[NoGraphOutput]:
    node_failed_a = TaskNode(function=fail_with_task, kwargs={"error_code": 'DELIBERATE_FAIL'})
    node_failed_b = TaskNode(
        function=check_upstream_skipped_task,  # Use task that returns success even with error input
        node_id='e2e_wf_check_upstream_skipped',
        waits_for=[node_failed_a],
        args_from={'input_result': node_failed_a},
        allow_failed_dependencies=AllowFailed.ALL,
    )
    return app.graph_workflow(
        nodes=[node_failed_a, node_failed_b],
        # Use success_policy: workflow succeeds if terminal task B completes
        success_policy=SuccessPolicy(
            cases=[SuccessCase(required=[node_failed_b])],
            optional=[node_failed_a],  # A is expected to fail
        ),
    )


# =============================================================================
# L5.6: SKIPPED propagation (A fails → B skipped → C sees UPSTREAM_SKIPPED)
# =============================================================================

@app.graph_workflow_builder('e2e_skipped_propagation')
def builder_skipped_propagation() -> GraphWorkflowSpec[NoGraphOutput]:
    node_skipped_a = TaskNode(function=fail_with_task, kwargs={"error_code": 'CAUSE_SKIP'})
    node_skipped_b = TaskNode(
        function=passthrough_task, kwargs={"value": 999},
        waits_for=[node_skipped_a],
        # allow_failed_dependencies=AllowFailed.NONE (default) means B will be SKIPPED when A fails
    )
    node_skipped_c = TaskNode(
        function=check_upstream_skipped_task,
        node_id='e2e_wf_check_upstream_skipped',
        waits_for=[node_skipped_b],
        args_from={'input_result': node_skipped_b},
        allow_failed_dependencies=AllowFailed.ALL,
    )
    return app.graph_workflow(
        nodes=[node_skipped_a, node_skipped_b, node_skipped_c],
        # Use success_policy: workflow succeeds if terminal task C completes
        success_policy=SuccessPolicy(
            cases=[SuccessCase(required=[node_skipped_c])],
            optional=[node_skipped_a, node_skipped_b],  # A fails, B gets skipped
        ),
    )


# =============================================================================
# L5.7: Join + ctx deps terminal gating (A, B → C with join=any, ctx from B)
# =============================================================================

@app.graph_workflow_builder('e2e_join_ctx_gating')
def builder_join_ctx_gating() -> GraphWorkflowSpec[NoGraphOutput]:
    node_join_ctx_a = TaskNode(function=slow_step_task, kwargs={"step": 'A', 'delay_ms': 100})
    node_join_ctx_b = TaskNode(function=slow_step_task, kwargs={"step": 'B', 'delay_ms': 300})
    node_join_ctx_c = TaskNode(
        function=ctx_reader_str_task,  # Use string reader since slow_step_task returns strings
        node_id='e2e_wf_ctx_reader_str',
        waits_for=[node_join_ctx_a, node_join_ctx_b],
        graph_context_from=[node_join_ctx_b],  # C needs B's result
        join='any',
    )
    return app.graph_workflow(
        nodes=[node_join_ctx_a, node_join_ctx_b, node_join_ctx_c],
    )


# =============================================================================
# L5.8: Complex fan-out with mixed args_from and ctx
#       A → {B, C} → D (D uses args_from from B and ctx for C)
# =============================================================================

@app.graph_workflow_builder('e2e_mixed_dataflow')
def builder_mixed_dataflow() -> GraphWorkflowSpec[NoGraphOutput]:
    node_mixed_a = TaskNode(function=produce_int_task, kwargs={"value": 7})
    node_mixed_b = TaskNode(
        function=double_task,
        waits_for=[node_mixed_a],
        args_from={'input_result': node_mixed_a},
    )
    node_mixed_c = TaskNode(
        function=produce_int_task, kwargs={"value": 3},
        waits_for=[node_mixed_a],
    )
    node_mixed_d = TaskNode(
        function=mixed_reader_task,
        node_id='e2e_wf_mixed_reader',
        waits_for=[node_mixed_b, node_mixed_c],
        args_from={'from_args': node_mixed_b},
        graph_context_from=[node_mixed_c],
    )
    return app.graph_workflow(
        nodes=[node_mixed_a, node_mixed_b, node_mixed_c, node_mixed_d],
    )


# =============================================================================
# L5.9: Transitive args_from chain (A → B → C)
# =============================================================================

@app.graph_workflow_builder('e2e_args_from_chain')
def builder_args_from_chain() -> GraphWorkflowSpec[NoGraphOutput]:
    node_chain_a = TaskNode(function=produce_int_task, kwargs={"value": 3})
    node_chain_b = TaskNode(
        function=double_task,
        waits_for=[node_chain_a],
        args_from={'input_result': node_chain_a},
    )
    node_chain_c = TaskNode(
        function=double_task,
        node_id='e2e_wf_double_chain',
        waits_for=[node_chain_b],
        args_from={'input_result': node_chain_b},
    )
    return app.graph_workflow(
        nodes=[node_chain_a, node_chain_b, node_chain_c],
    )


# =============================================================================
# L5.10: Failed dep with args_from, no success_policy (workflow FAILED)
# =============================================================================

@app.graph_workflow_builder('e2e_args_from_fail_workflow')
def builder_args_from_fail_workflow() -> GraphWorkflowSpec[NoGraphOutput]:
    node_fail_np_a = TaskNode(function=fail_with_task, kwargs={"error_code": 'DATAFLOW_FAIL'})
    node_fail_np_b = TaskNode(
        function=double_task,
        waits_for=[node_fail_np_a],
        args_from={'input_result': node_fail_np_a},
        # allow_failed_dependencies=AllowFailed.NONE (default): B should be SKIPPED
    )
    return app.graph_workflow(
        nodes=[node_fail_np_a, node_fail_np_b],
    )


# =============================================================================
# L5.11: args_from with dict result (serialization round-trip)
# =============================================================================

@app.graph_workflow_builder('e2e_args_from_dict')
def builder_args_from_dict() -> GraphWorkflowSpec[NoGraphOutput]:
    node_dict_a = TaskNode(function=produce_dict_task, kwargs={"value": 'test_value'})
    node_dict_b = TaskNode(
        function=receive_dict_task,
        node_id='e2e_wf_receive_dict',
        waits_for=[node_dict_a],
        args_from={'input_result': node_dict_a},
    )
    return app.graph_workflow(
        nodes=[node_dict_a, node_dict_b],
    )


# =============================================================================
# L5.12: Same node via both args_from and graph_context (dual injection)
# =============================================================================

@app.graph_workflow_builder('e2e_dual_injection')
def builder_dual_injection() -> GraphWorkflowSpec[NoGraphOutput]:
    node_dual_a = TaskNode(
        function=produce_int_task,
        node_id=DUAL_SOURCE_ID,
        kwargs={"value": 77},
    )
    node_dual_b = TaskNode(
        function=dual_reader_task,
        node_id='e2e_wf_dual_reader',
        waits_for=[node_dual_a],
        args_from={'from_args': node_dual_a},
        graph_context_from=[node_dual_a],
    )
    return app.graph_workflow(
        nodes=[node_dual_a, node_dual_b],
    )


# =============================================================================
# L6: Workflow Advanced Semantics Tasks
# =============================================================================

import os
from enum import Enum
from horsies.core.models.tasks import RetryPolicy


class WorkflowRetryCode(str, Enum):
    """The code that ``e2e_wf_retry_then_ok`` retries on."""

    RETRY_NEEDED = 'RETRY_NEEDED'


@app.task(name='e2e_wf_mark')
def mark_task(
    *, value: str,
    graph_context: GraphContext | None = None,
) -> Result[str, TaskError]:
    """Returns the provided value."""
    time.sleep(0.05)
    _ = graph_context
    return Ok(value)


@app.task(name='e2e_wf_slow_mark')
def slow_mark_task(*, value: str, delay_ms: int = 200) -> Result[str, TaskError]:
    """Returns value after sleeping for delay_ms."""
    time.sleep(delay_ms / 1000)
    return Ok(value)


@app.task(
    name='e2e_wf_retry_then_ok',
    error_codes=WorkflowRetryCode,
    retry_policy=RetryPolicy.exponential(
        base_seconds=1, max_retries=3, retry_for=[WorkflowRetryCode.RETRY_NEEDED],
    ),
)
def retry_then_ok_task(
    *, counter_file: str, succeed_on_attempt: int = 2
) -> Result[str, TaskError]:
    """
    Fails until attempt number reaches succeed_on_attempt.
    Uses a file to track attempts across retries.
    """
    time.sleep(0.05)

    # Read current attempt count
    attempt = 1
    if os.path.exists(counter_file):
        with open(counter_file, 'r') as f:
            attempt = int(f.read().strip()) + 1

    # Write updated attempt count
    with open(counter_file, 'w') as f:
        f.write(str(attempt))

    if attempt < succeed_on_attempt:
        return Err(
            TaskError(
                code='RETRY_NEEDED',
                message=f'Attempt {attempt}, need {succeed_on_attempt}',
            )
        )

    return Ok(f'succeeded_on_attempt_{attempt}')


# =============================================================================
# L6.1: Join=any with ctx gating (A, B → C with join=any, ctx from B)
# Already defined above as spec_join_ctx_gating in L5.7
# =============================================================================


# =============================================================================
# L6.2: Join=quorum with ctx gating (A, B, C → D with join=quorum, ctx from C)
# =============================================================================

@app.graph_workflow_builder('e2e_quorum_ctx_gating')
def builder_quorum_ctx_gating() -> GraphWorkflowSpec[NoGraphOutput]:
    node_quorum_a = TaskNode(function=slow_mark_task, kwargs={"value": 'A', 'delay_ms': 100})
    node_quorum_b = TaskNode(function=slow_mark_task, kwargs={"value": 'B', 'delay_ms': 150})
    node_quorum_c = TaskNode(function=slow_mark_task, kwargs={"value": 'C', 'delay_ms': 300})
    node_quorum_d = TaskNode(
        function=ctx_reader_str_task,  # Use string-aware ctx reader
        waits_for=[node_quorum_a, node_quorum_b, node_quorum_c],
        graph_context_from=[node_quorum_c],  # D needs C's result for ctx
        join='quorum',
        min_success=2,
    )
    return app.graph_workflow(
        nodes=[node_quorum_a, node_quorum_b, node_quorum_c, node_quorum_d],
    )


# =============================================================================
# L6.4-L6.5: Pause/Resume semantics
# =============================================================================

# A longer pipeline for pause testing
@app.graph_workflow_builder('e2e_pausable')
def builder_pausable() -> GraphWorkflowSpec[NoGraphOutput]:
    node_pause_a = TaskNode(function=slow_mark_task, kwargs={"value": 'A', 'delay_ms': 100})
    node_pause_b = TaskNode(
        function=slow_mark_task, kwargs={"value": 'B', 'delay_ms': 200}, waits_for=[node_pause_a]
    )
    node_pause_c = TaskNode(
        function=slow_mark_task, kwargs={"value": 'C', 'delay_ms': 200}, waits_for=[node_pause_b]
    )
    node_pause_d = TaskNode(
        function=slow_mark_task, kwargs={"value": 'D', 'delay_ms': 100}, waits_for=[node_pause_c]
    )
    return app.graph_workflow(
        nodes=[node_pause_a, node_pause_b, node_pause_c, node_pause_d],
    )


# =============================================================================
# L6.6: Success policy satisfied (A required, B optional)
# =============================================================================

@app.graph_workflow_builder('e2e_success_policy_satisfied')
def builder_success_policy_satisfied() -> GraphWorkflowSpec[NoGraphOutput]:
    node_sp_a = TaskNode(function=mark_task, kwargs={"value": 'required_A'})
    node_sp_b_fail = TaskNode(function=fail_task, kwargs={"error_code": 'OPTIONAL_FAIL'})
    return app.graph_workflow(
        nodes=[node_sp_a, node_sp_b_fail],
        success_policy=SuccessPolicy(
            cases=[SuccessCase(required=[node_sp_a])],
            optional=[node_sp_b_fail],
        ),
    )


# =============================================================================
# L6.7: Success policy not met (A and B required, B fails)
# =============================================================================

@app.graph_workflow_builder('e2e_success_policy_not_met')
def builder_success_policy_not_met() -> GraphWorkflowSpec[NoGraphOutput]:
    node_sp_req_a = TaskNode(function=mark_task, kwargs={"value": 'required_A'})
    node_sp_req_b_fail = TaskNode(function=fail_task, kwargs={"error_code": 'REQUIRED_FAIL'})
    return app.graph_workflow(
        nodes=[node_sp_req_a, node_sp_req_b_fail],
        success_policy=SuccessPolicy(
            cases=[SuccessCase(required=[node_sp_req_a, node_sp_req_b_fail])],
        ),
    )


# =============================================================================
# L6.8: Multiple success cases (case1: A required, case2: B required)
# =============================================================================

@app.graph_workflow_builder('e2e_success_policy_multi')
def builder_success_policy_multi() -> GraphWorkflowSpec[NoGraphOutput]:
    node_sp_multi_a_fail = TaskNode(function=fail_task, kwargs={"error_code": 'CASE1_FAIL'})
    node_sp_multi_b = TaskNode(function=mark_task, kwargs={"value": 'case2_ok'})
    return app.graph_workflow(
        nodes=[node_sp_multi_a_fail, node_sp_multi_b],
        success_policy=SuccessPolicy(
            cases=[
                SuccessCase(
                    required=[node_sp_multi_a_fail]
                ),  # Case 1: A must succeed (will fail)
                SuccessCase(
                    required=[node_sp_multi_b]
                ),  # Case 2: B must succeed (will pass)
            ],
        ),
    )


# =============================================================================
# L6.9: Recovery test workflow
# Note: Recovery tests are more about simulating stuck states,
# done dynamically in tests
# =============================================================================


# =============================================================================
# L6.10: Workflow task retries (task with retry policy)
# Note: counter_file is passed dynamically in tests
# =============================================================================

# This spec is created dynamically in tests since counter_file varies


# =============================================================================
# L6.2b: Join=quorum impossible (A fails, B fails, C ok → D with min_success=3)
# =============================================================================

@app.graph_workflow_builder('e2e_quorum_impossible')
def builder_quorum_impossible() -> GraphWorkflowSpec[NoGraphOutput]:
    node_qi_a = TaskNode(function=fail_task, kwargs={"error_code": 'QI_FAIL_A'})
    node_qi_b = TaskNode(function=fail_task, kwargs={"error_code": 'QI_FAIL_B'})
    node_qi_c = TaskNode(function=mark_task, kwargs={"value": 'C_ok'})
    node_qi_d = TaskNode(
        function=mark_task, kwargs={"value": 'D_should_skip'},
        waits_for=[node_qi_a, node_qi_b, node_qi_c],
        join='quorum',
        min_success=3,
    )
    return app.graph_workflow(
        nodes=[node_qi_a, node_qi_b, node_qi_c, node_qi_d],
    )


# =============================================================================
# L6.2c: Join=any with all deps failing (A fails, B fails → C with join=any)
# =============================================================================

@app.graph_workflow_builder('e2e_join_any_all_fail')
def builder_join_any_all_fail() -> GraphWorkflowSpec[NoGraphOutput]:
    node_jaf_a = TaskNode(function=fail_task, kwargs={"error_code": 'JAF_FAIL_A'})
    node_jaf_b = TaskNode(function=fail_task, kwargs={"error_code": 'JAF_FAIL_B'})
    node_jaf_c = TaskNode(
        function=mark_task, kwargs={"value": 'C_should_skip'},
        waits_for=[node_jaf_a, node_jaf_b],
        join='any',
    )
    return app.graph_workflow(
        nodes=[node_jaf_a, node_jaf_b, node_jaf_c],
    )


# =============================================================================
# L6.11: on_error=PAUSE (A → B(fail) → C, auto-pause on B failure)
# =============================================================================

from horsies.core.models.workflow import OnError

@app.graph_workflow_builder('e2e_on_error_pause')
def builder_on_error_pause() -> GraphWorkflowSpec[NoGraphOutput]:
    node_oep_a = TaskNode(function=step_task, kwargs={"step": 'A'})
    node_oep_b = TaskNode(function=fail_task, kwargs={"error_code": 'PAUSE_FAIL'}, waits_for=[node_oep_a])
    node_oep_c = TaskNode(function=step_task, kwargs={"step": 'C'}, waits_for=[node_oep_b])
    return app.graph_workflow(
        nodes=[node_oep_a, node_oep_b, node_oep_c],
        on_error=OnError.PAUSE,
    )


# =============================================================================
# L7: child graph node full lifecycle matrix
# =============================================================================

from horsies import from_node


class E2ESubCat(BaseModel):
    kind: Literal['cat'] = 'cat'
    name: str


class E2ESubDog(BaseModel):
    kind: Literal['dog'] = 'dog'
    name: str
    bark_volume: int


E2ESubPet: TypeAlias = Annotated[
    E2ESubCat | E2ESubDog,
    Field(discriminator='kind'),
]


@app.task(name='e2e_sub_int_ok')
def e2e_sub_int_ok_task(*, value: int = 11) -> Result[int, TaskError]:
    time.sleep(0.05)
    return Ok(value)


@app.task(name='e2e_sub_int_fail')
def e2e_sub_int_fail_task(*, error_code: str) -> Result[int, TaskError]:
    time.sleep(0.05)
    return Err(
        TaskError(code=error_code, message=f'Subworkflow failed: {error_code}'),
    )


@app.task(name='e2e_sub_report_input')
def e2e_sub_report_input_task(
    *, input_is_err: bool,
    input_error_code: str | None,
    input_value: int | None,
) -> Result[dict[str, JsonValue], TaskError]:
    time.sleep(0.05)
    return Ok({
        'input_is_err': input_is_err,
        'input_error_code': input_error_code,
        'input_value': input_value,
    })


@app.task(name='e2e_sub_probe_failed_child')
def e2e_sub_probe_failed_child_task(
    *, child_result: TaskOutcome[int, TaskError],
    graph_context: GraphContext | None = None,
) -> Result[dict[str, JsonValue], TaskError]:
    time.sleep(0.05)

    args_err: TaskError | None
    match child_result:
        case Failed(error):
            args_err = error
        case Succeeded():
            args_err = None
    ctx_err: TaskError | None = None
    summary_status: str | None = None
    summary_failed_tasks: int | None = None
    summary_error_summary: str | None = None
    ctx_lookup_ok = False
    summary_lookup_ok = False

    if graph_context is not None:
        try:
            ctx_result = graph_context.result_for(NodeKey[int](SUB_FAILURE_PROBE_CHILD_ID))
            ctx_lookup_ok = True
            match ctx_result:
                case Failed(error):
                    ctx_err = error
                case Succeeded():
                    ctx_err = None
        except Exception as exc:
            ctx_err = TaskError(
                code='CTX_LOOKUP_FAILED',
                message=f'{type(exc).__name__}: {exc}',
            )

        try:
            summary = graph_context.summary_for(
                e2e_sub_fail_workflow.node(node_id=SUB_FAILURE_PROBE_CHILD_ID)(),
            )
            summary_lookup_ok = True
            summary_status = summary.status.value
            summary_failed_tasks = summary.failed_nodes
            summary_error_summary = summary.error_summary
        except Exception as exc:
            summary_error_summary = f'{type(exc).__name__}: {exc}'

    return Ok({
        'args_lookup_ok': True,
        'args_is_subworkflow_error': isinstance(args_err, ChildRunFailure),
        'args_sub_workflow_id': (
            args_err.child_run_id if isinstance(args_err, ChildRunFailure) else None
        ),
        'ctx_lookup_ok': ctx_lookup_ok,
        'ctx_is_subworkflow_error': isinstance(ctx_err, ChildRunFailure),
        'ctx_sub_workflow_id': (
            ctx_err.child_run_id if isinstance(ctx_err, ChildRunFailure) else None
        ),
        'ids_match': (
            isinstance(args_err, ChildRunFailure)
            and isinstance(ctx_err, ChildRunFailure)
            and args_err.child_run_id == ctx_err.child_run_id
        ),
        'summary_lookup_ok': summary_lookup_ok,
        'summary_status': summary_status,
        'summary_failed_tasks': summary_failed_tasks,
        'summary_error_summary': summary_error_summary,
    })


@app.task(name='e2e_sub_probe_success_ctx')
def e2e_sub_probe_success_ctx_task(
    *, graph_context: GraphContext | None = None,
) -> Result[dict[str, JsonValue], TaskError]:
    time.sleep(0.05)

    result_ok = False
    result_value: int | None = None
    result_error_code: str | None = None
    summary_status: str | None = None
    summary_output: JsonValue = None
    summary_completed_tasks: int | None = None
    summary_lookup_ok = False

    if graph_context is None:
        return Err(
            TaskError(code='NO_CTX', message='GraphContext not provided'),
        )

    try:
        match graph_context.result_for(NodeKey[int](SUB_SUCCESS_CTX_CHILD_ID)):
            case Succeeded(value):
                result_ok = True
                result_value = value
            case Failed(error):
                result_ok = False
                result_error_code = str(error.code)
    except Exception as exc:
        result_error_code = f'{type(exc).__name__}: {exc}'

    try:
        summary = graph_context.summary_for(
            e2e_sub_ok_workflow.node(node_id=SUB_SUCCESS_CTX_CHILD_ID)(),
        )
        summary_lookup_ok = True
        summary_status = summary.status.value
        summary_output = summary.output
        summary_completed_tasks = summary.completed_nodes
    except Exception as exc:
        summary_status = f'{type(exc).__name__}: {exc}'

    return Ok({
        'result_ok': result_ok,
        'result_value': result_value,
        'result_error_code': result_error_code,
        'summary_lookup_ok': summary_lookup_ok,
        'summary_status': summary_status,
        'summary_output': summary_output,
        'summary_completed_tasks': summary_completed_tasks,
    })


@app.task(name='e2e_sub_pet_report')
def e2e_sub_pet_report_task(
    *, saw_dog_at_build: bool,
    type_name_at_build: str,
    kind_at_build: str | None,
    bark_volume_at_build: int | None,
) -> Result[dict[str, JsonValue], TaskError]:
    time.sleep(0.05)
    return Ok({
        'saw_dog_at_build': saw_dog_at_build,
        'type_name_at_build': type_name_at_build,
        'kind_at_build': kind_at_build,
        'bark_volume_at_build': bark_volume_at_build,
    })


@app.graph_workflow_builder('e2e_sub_ok_workflow')
def e2e_sub_ok_workflow() -> GraphWorkflowSpec[int]:
    child = TaskNode(function=e2e_sub_int_ok_task, kwargs={'value': 11})
    return app.graph_workflow(nodes=[child], output=child, on_error=OnError.FAIL)


@app.graph_workflow_builder('e2e_sub_fail_workflow')
def e2e_sub_fail_workflow() -> GraphWorkflowSpec[int]:
    child = TaskNode(
        function=e2e_sub_int_fail_task,
        kwargs={'error_code': 'E2E_SUB_CHILD_FAIL'},
    )
    return app.graph_workflow(nodes=[child], output=child, on_error=OnError.FAIL)


@app.graph_workflow_builder('e2e_sub_nested_ok_middle_workflow')
def e2e_sub_nested_ok_middle_workflow() -> GraphWorkflowSpec[int]:
    child = e2e_sub_ok_workflow.node()()
    return app.graph_workflow(nodes=[child], output=child, on_error=OnError.FAIL)


@app.graph_workflow_builder('e2e_sub_nested_fail_middle_workflow')
def e2e_sub_nested_fail_middle_workflow() -> GraphWorkflowSpec[int]:
    child = e2e_sub_fail_workflow.node()()
    return app.graph_workflow(nodes=[child], output=child, on_error=OnError.FAIL)


@app.graph_workflow_builder('e2e_sub_param_workflow')
def e2e_sub_param_workflow(
    *,
    value: TaskOutcome[int, TaskError],
) -> GraphWorkflowSpec[int]:
    match value:
        case Succeeded(succeeded_value):
            raw_value = succeeded_value
        case Failed():
            raw_value = -1
    child = TaskNode(function=e2e_sub_int_ok_task, kwargs={'value': raw_value})
    return app.graph_workflow(nodes=[child], output=child, on_error=OnError.FAIL)


e2e_sub_param_workflow.add_check_case(value=Succeeded(1))
e2e_sub_param_workflow.add_check_case(
    value=Failed(TaskError(code='E2E_CHECK', message='check case')),
)


@app.graph_workflow_builder('e2e_sub_failed_input_workflow')
def e2e_sub_failed_input_workflow(
    *,
    value: TaskOutcome[int, TaskError],
) -> GraphWorkflowSpec[dict[str, JsonValue]]:
    input_kwargs: dict[str, JsonValue]
    match value:
        case Failed(error):
            input_kwargs = {
                'input_is_err': True,
                'input_error_code': str(error.code),
                'input_value': None,
            }
        case Succeeded(succeeded_value):
            input_kwargs = {
                'input_is_err': False,
                'input_error_code': None,
                'input_value': succeeded_value,
            }
    child = TaskNode(
        function=e2e_sub_report_input_task,
        kwargs=input_kwargs,
    )
    return app.graph_workflow(nodes=[child], output=child, on_error=OnError.FAIL)


e2e_sub_failed_input_workflow.add_check_case(value=Succeeded(1))
e2e_sub_failed_input_workflow.add_check_case(
    value=Failed(TaskError(code='E2E_CHECK', message='check case')),
)


@app.graph_workflow_builder('e2e_sub_typed_kwarg_workflow')
def e2e_sub_typed_kwarg_workflow(
    *,
    pet: E2ESubPet,
) -> GraphWorkflowSpec[dict[str, JsonValue]]:
    child = TaskNode(
        function=e2e_sub_pet_report_task,
        kwargs={
            'saw_dog_at_build': isinstance(pet, E2ESubDog),
            'type_name_at_build': type(pet).__name__,
            'kind_at_build': getattr(pet, 'kind', None),
            'bark_volume_at_build': getattr(pet, 'bark_volume', None),
        },
    )
    return app.graph_workflow(nodes=[child], output=child, on_error=OnError.FAIL)


e2e_sub_typed_kwarg_workflow.add_check_case(pet=E2ESubDog(name='Ada', bark_volume=7))


@app.graph_workflow_builder('e2e_sub_slow_workflow')
def e2e_sub_slow_workflow(
    *,
    value: str = 'slow_child',
    delay_ms: int = 1_000,
) -> GraphWorkflowSpec[str]:
    child = TaskNode(
        function=slow_mark_task,
        kwargs={'value': value, 'delay_ms': delay_ms},
    )
    return app.graph_workflow(nodes=[child], output=child, on_error=OnError.FAIL)


@app.graph_workflow_builder('e2e_sub_nested_slow_middle_workflow')
def e2e_sub_nested_slow_middle_workflow() -> GraphWorkflowSpec[str]:
    child = e2e_sub_slow_workflow.node()(value='nested_slow_leaf', delay_ms=1_000)
    return app.graph_workflow(nodes=[child], output=child, on_error=OnError.FAIL)


@app.graph_workflow_builder('e2e_sub_retry_workflow')
def e2e_sub_retry_workflow(
    *,
    counter_file: str,
    succeed_on_attempt: int,
) -> GraphWorkflowSpec[str]:
    child = TaskNode(
        function=retry_then_ok_task,
        kwargs={
            'counter_file': counter_file,
            'succeed_on_attempt': succeed_on_attempt,
        },
    )
    return app.graph_workflow(nodes=[child], output=child, on_error=OnError.FAIL)


e2e_sub_retry_workflow.add_check_case(
    counter_file='e2e_sub_retry_check_counter',
    succeed_on_attempt=1,
)


@app.graph_workflow_builder('e2e_sub_expired_workflow')
def e2e_sub_expired_workflow(
    *,
    expires_in_ms: int = -100,
) -> GraphWorkflowSpec[str]:
    child = TaskNode(
        function=mark_task,
        kwargs={'value': 'expired_child'},
        good_until=(
            datetime.now(timezone.utc) + timedelta(milliseconds=expires_in_ms)
        ),
    )
    return app.graph_workflow(nodes=[child], output=child, on_error=OnError.FAIL)


@app.graph_workflow_builder('e2e_subworkflow_success_full_surface')
def builder_subworkflow_success_full_surface() -> GraphWorkflowSpec[int]:
    node_e2e_sub_success_child = e2e_sub_ok_workflow.node(node_id=SUB_SUCCESS_CHILD_ID)()
    return app.graph_workflow(
        nodes=[node_e2e_sub_success_child],
        output=node_e2e_sub_success_child,
    )


@app.graph_workflow_builder('e2e_subworkflow_failure_fail_policy')
def builder_subworkflow_failure_fail_policy() -> GraphWorkflowSpec[int]:
    node_e2e_sub_failure_child = e2e_sub_fail_workflow.node(node_id=SUB_FAILURE_CHILD_ID)()
    return app.graph_workflow(
        nodes=[node_e2e_sub_failure_child],
        output=node_e2e_sub_failure_child,
        on_error=OnError.FAIL,
    )


@app.graph_workflow_builder('e2e_subworkflow_failure_pause_policy')
def builder_subworkflow_failure_pause_policy() -> GraphWorkflowSpec[int]:
    node_e2e_sub_pause_child = e2e_sub_fail_workflow.node(node_id='e2e_sub_pause_child')()
    return app.graph_workflow(
        nodes=[node_e2e_sub_pause_child],
        output=node_e2e_sub_pause_child,
        on_error=OnError.PAUSE,
    )


@app.graph_workflow_builder('e2e_subworkflow_success_ctx_probe')
def builder_subworkflow_success_ctx_probe() -> GraphWorkflowSpec[dict[str, JsonValue]]:
    node_e2e_sub_success_ctx_child = e2e_sub_ok_workflow.node(node_id=SUB_SUCCESS_CTX_CHILD_ID)()
    node_e2e_sub_success_ctx_probe = TaskNode(
        function=e2e_sub_probe_success_ctx_task,
        node_id='e2e_sub_success_ctx_probe',
        waits_for=[node_e2e_sub_success_ctx_child],
        graph_context_from=[node_e2e_sub_success_ctx_child],
    )
    return app.graph_workflow(
        nodes=[node_e2e_sub_success_ctx_child, node_e2e_sub_success_ctx_probe],
        output=node_e2e_sub_success_ctx_probe,
    )


@app.graph_workflow_builder('e2e_subworkflow_failure_args_ctx_probe')
def builder_subworkflow_failure_args_ctx_probe() -> GraphWorkflowSpec[dict[str, JsonValue]]:
    node_e2e_sub_failure_probe_child = e2e_sub_fail_workflow.node(node_id=SUB_FAILURE_PROBE_CHILD_ID)()
    node_e2e_sub_failure_probe = TaskNode(
        function=e2e_sub_probe_failed_child_task,
        node_id='e2e_sub_failure_probe',
        waits_for=[node_e2e_sub_failure_probe_child],
        args_from={'child_result': node_e2e_sub_failure_probe_child},
        graph_context_from=[node_e2e_sub_failure_probe_child],
        allow_failed_dependencies=AllowFailed.ALL,
    )
    return app.graph_workflow(
        nodes=[node_e2e_sub_failure_probe_child, node_e2e_sub_failure_probe],
        output=node_e2e_sub_failure_probe,
        success_policy=SuccessPolicy(
            cases=[SuccessCase(required=[node_e2e_sub_failure_probe])],
            optional=[node_e2e_sub_failure_probe_child],
        ),
    )


@app.graph_workflow_builder('e2e_subworkflow_outputless_success_policy')
def builder_subworkflow_outputless_success_policy() -> GraphWorkflowSpec[NoGraphOutput]:
    node_e2e_sub_outputless_ok = TaskNode(
        function=mark_task,
        node_id=SUB_OUTPUTLESS_OK_ID,
        kwargs={'value': 'required_ok'},
    )
    node_e2e_sub_outputless_fail_child = e2e_sub_fail_workflow.node(node_id=SUB_OUTPUTLESS_FAIL_CHILD_ID)()
    return app.graph_workflow(
        nodes=[node_e2e_sub_outputless_ok, node_e2e_sub_outputless_fail_child],
        success_policy=SuccessPolicy(
            cases=[SuccessCase(required=[node_e2e_sub_outputless_ok])],
            optional=[node_e2e_sub_outputless_fail_child],
        ),
    )


@app.graph_workflow_builder('e2e_subworkflow_parallel_success_failure')
def builder_subworkflow_parallel_success_failure() -> GraphWorkflowSpec[NoGraphOutput]:
    node_e2e_sub_parallel_ok_child = e2e_sub_ok_workflow.node(node_id=SUB_PARALLEL_OK_CHILD_ID)()
    node_e2e_sub_parallel_fail_child = e2e_sub_fail_workflow.node(node_id=SUB_PARALLEL_FAIL_CHILD_ID)()
    return app.graph_workflow(
        nodes=[node_e2e_sub_parallel_ok_child, node_e2e_sub_parallel_fail_child],
        success_policy=SuccessPolicy(
            cases=[SuccessCase(required=[node_e2e_sub_parallel_ok_child])],
            optional=[node_e2e_sub_parallel_fail_child],
        ),
    )


@app.graph_workflow_builder('e2e_subworkflow_nested_success')
def builder_subworkflow_nested_success() -> GraphWorkflowSpec[int]:
    node_e2e_sub_nested_success_child = e2e_sub_nested_ok_middle_workflow.node(node_id='e2e_sub_nested_success_child')()
    return app.graph_workflow(
        nodes=[node_e2e_sub_nested_success_child],
        output=node_e2e_sub_nested_success_child,
    )


@app.graph_workflow_builder('e2e_subworkflow_nested_failure')
def builder_subworkflow_nested_failure() -> GraphWorkflowSpec[int]:
    node_e2e_sub_nested_failure_child = e2e_sub_nested_fail_middle_workflow.node(node_id='e2e_sub_nested_failure_child')()
    return app.graph_workflow(
        nodes=[node_e2e_sub_nested_failure_child],
        output=node_e2e_sub_nested_failure_child,
    )


@app.graph_workflow_builder('e2e_subworkflow_build_with_args_from')
def builder_subworkflow_build_with_args_from() -> GraphWorkflowSpec[int]:
    node_e2e_sub_param_source = TaskNode(
        function=produce_int_task,
        node_id='e2e_sub_param_source',
        kwargs={'value': 37},
    )
    node_e2e_sub_param_child = e2e_sub_param_workflow.node(node_id='e2e_sub_param_child')(
        value=from_node(node_e2e_sub_param_source),
    )
    return app.graph_workflow(
        nodes=[node_e2e_sub_param_source, node_e2e_sub_param_child],
        output=node_e2e_sub_param_child,
    )


@app.graph_workflow_builder('e2e_subworkflow_allow_failed_dependencies_to_build_with')
def builder_subworkflow_allow_failed_dependencies_to_build_with() -> GraphWorkflowSpec[dict[str, JsonValue]]:
    node_e2e_sub_failed_input_source = TaskNode(
        function=fail_task,
        node_id=SUB_FAILED_INPUT_SOURCE_ID,
        kwargs={'error_code': 'E2E_UPSTREAM_FAIL'},
    )
    node_e2e_sub_failed_input_child = e2e_sub_failed_input_workflow.node(
        node_id=SUB_FAILED_INPUT_CHILD_ID,
        allow_failed_dependencies=AllowFailed.ALL,
    )(value=from_node(node_e2e_sub_failed_input_source))
    return app.graph_workflow(
        nodes=[node_e2e_sub_failed_input_source, node_e2e_sub_failed_input_child],
        output=node_e2e_sub_failed_input_child,
        success_policy=SuccessPolicy(
            cases=[SuccessCase(required=[node_e2e_sub_failed_input_child])],
            optional=[node_e2e_sub_failed_input_source],
        ),
    )


@app.graph_workflow_builder('e2e_subworkflow_static_kwargs_preserve_types')
def builder_subworkflow_static_kwargs_preserve_types() -> GraphWorkflowSpec[dict[str, JsonValue]]:
    node_e2e_sub_typed_kwarg_child = e2e_sub_typed_kwarg_workflow.node(node_id='e2e_sub_typed_kwarg_child')(
        pet=E2ESubDog(name='Ada', bark_volume=7),
    )
    return app.graph_workflow(
        nodes=[node_e2e_sub_typed_kwarg_child],
        output=node_e2e_sub_typed_kwarg_child,
    )
