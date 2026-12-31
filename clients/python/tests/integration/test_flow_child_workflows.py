# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""Child graphs inside a graph on the test runtime: values, failures, joins, skips and reads of the child run.

A child node is a step of the parent graph. Its run is read from the step (`StepHasRun`) and from `app.workflow_run`.
"""

from __future__ import annotations

from datetime import timedelta
import pytest

import perennial

import perennial.sets
from tests.flow_support import (
    FLOW_TASKS,
    ErrorText,
    Num,
    Nums,
    end_of,
    error_text_task,
    fail_task,
    is_completed_step,
    is_failed_step,
    is_skipped_step,
    node_of,
    ok_task,
    open_runtime,
    run_idle,
    run_state_of,
    start_graph,
    sum_task,
)


@perennial.graph(
    'ch_child_ok',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _child_ok(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    only = g.task('only', ok_task, data)
    return g.end(output=only, completes_when=perennial.AllOf(only))


@perennial.graph(
    'ch_child_fail',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _child_fail(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    only = g.task('only', fail_task, data)
    return g.end(output=only, completes_when=perennial.AllOf(only))


@perennial.graph(
    'ch_child_slow',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(hours=3)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _child_slow(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    pause = g.sleep('pause', timedelta(hours=1))
    only = g.task('only', ok_task, data, waits_for=perennial.AllOf(pause))
    return g.end(output=only, completes_when=perennial.AllOf(only))


@perennial.graph(
    'ch_child_shards',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Nums(values=(1, 2)),),
)
def _child_shards(g: perennial.GraphBuilder, data: Nums) -> perennial.GraphEnd[int]:
    shards = [g.task(f'shard_{i}', ok_task, Num(n=value)) for i, value in enumerate(data.values)]
    total = g.task(
        'total', sum_task, Nums(values=perennial.values_of(shards)), waits_for=perennial.AllOf(*shards)
    )
    return g.end(output=total, completes_when=perennial.AllOf(total))


@perennial.graph(
    'ch_child_reads_error',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(ErrorText(outcome=perennial.Completed(1)),),
)
def _child_reads_error(g: perennial.GraphBuilder, data: ErrorText) -> perennial.GraphEnd[str]:
    text = g.task('text', error_text_task, data)
    return g.end(output=text, completes_when=perennial.AllOf(text))


@perennial.graph(
    'ch_child_with_failed_optional_grandchild',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _child_with_failed_optional_grandchild(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    required = g.task('required', ok_task, data)
    optional = g.child('optional_grandchild', _child_fail, data)
    return g.end(output=required, completes_when=perennial.AllOf(required, optional.ended()))


@perennial.graph(
    'ch_child_of_a_failing_child',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _child_of_a_failing_child(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    inner = g.child('grandchild', _child_fail, data)
    return g.end(output=inner, completes_when=perennial.AllOf(inner))


def _graph(
    name: str, *, checks: tuple[Num, *tuple[Num, ...]] = (Num(n=1),), deadline: timedelta = timedelta(minutes=30)
) -> perennial.GraphDecorator[Num]:
    return perennial.graph(
        name,
        version=1,
        execution=perennial.Execution.SHARED,
        deadline=perennial.RunDeadline.after(deadline),
        retention=perennial.Retention.days(7),
        check_inputs=checks,
    )


@_graph('ch_parent_reads_child')
def _parent_reads_child(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    child = g.child('child', _child_ok, data)
    later = g.task('later', ok_task, Num(n=child.value()), waits_for=perennial.AllOf(child))
    return g.end(output=later, completes_when=perennial.AllOf(later))


@_graph('ch_parent_required_task_and_failed_child')
def _parent_required_task_and_failed_child(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    required = g.task('required', ok_task, data)
    failed = g.child('failed_child', _child_fail, data)
    return g.end(output=required, completes_when=perennial.AllOf(required, failed.ended()))


@_graph('ch_parent_two_children')
def _parent_two_children(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    good = g.child('good_child', _child_ok, data)
    bad = g.child('bad_child', _child_fail, data)
    done = g.task('done', ok_task, Num(n=9), waits_for=perennial.AllOf(good, bad.ended()))
    return g.end(output=done, completes_when=perennial.AllOf(done))


@_graph('ch_parent_grandchild_fails')
def _parent_grandchild_fails(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    child = g.child('child', _child_of_a_failing_child, data)
    return g.end(output=child, completes_when=perennial.AllOf(child))


@_graph('ch_parent_runtime_built_child', checks=(Num(n=3),))
def _parent_runtime_built_child(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    child = g.child('shards', _child_shards, Nums(values=tuple(range(1, data.n + 1))))
    return g.end(output=child, completes_when=perennial.AllOf(child))


@_graph('ch_parent_child_reads_failed_task')
def _parent_child_reads_failed_task(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[str]:
    failed = g.task('failed', fail_task, data)
    child = g.child(
        'reader_child',
        _child_reads_error,
        ErrorText(outcome=failed.outcome()),
        waits_for=perennial.AllOf(failed.ended()),
    )
    return g.end(output=child, completes_when=perennial.AllOf(child, failed.ended()))


@_graph('ch_parent_child_after_a_required_failure')
def _parent_child_after_a_required_failure(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[str]:
    failed = g.task('failed', fail_task, data)
    failed_too = g.task('failed_too', fail_task, data)
    child = g.child(
        'reader_child',
        _child_reads_error,
        ErrorText(outcome=failed.outcome()),
        waits_for=perennial.AllOf(failed.ended(), failed_too.ended()),
    )
    # The end needs one of the two tasks, so no check can say before the run that the child never runs.
    return g.end(output=child, completes_when=perennial.AllOf(child, perennial.AnyOf(failed, failed_too)))


@_graph('ch_parent_any_child_all_fail')
def _parent_any_child_all_fail(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    one = g.task('one', fail_task, data)
    two = g.task('two', fail_task, data)
    child = g.child('child', _child_ok, data, waits_for=perennial.AnyOf(one, two))
    return g.end(output=child, completes_when=perennial.AllOf(child))


@_graph('ch_parent_quorum_met')
def _parent_quorum_met(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    one = g.child('one', _child_ok, data)
    two = g.child('two', _child_ok, data)
    three = g.child('three', _child_fail, data)
    join_child = g.child('join_child', _child_ok, data, waits_for=perennial.QuorumOf(2, one, two, three))
    return g.end(output=join_child, completes_when=perennial.AllOf(join_child))


@_graph('ch_parent_quorum_unmet')
def _parent_quorum_unmet(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    one = g.child('one', _child_ok, data)
    # The two failures come after the end of `one`: a quorum that can no longer be met fails the graph, and cancels an open child.
    two = g.child('two', _child_fail, data, waits_for=perennial.AllOf(one))
    three = g.child('three', _child_fail, data, waits_for=perennial.AllOf(one))
    join_child = g.child('join_child', _child_ok, data, waits_for=perennial.QuorumOf(2, one, two, three))
    return g.end(output=join_child, completes_when=perennial.AllOf(join_child))


@_graph('ch_parent_quorum_impossible_while_a_parent_runs', deadline=timedelta(hours=3))
def _parent_quorum_impossible_while_a_parent_runs(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    one = g.child('one', _child_fail, data)
    two = g.child('two', _child_fail, data)
    slow = g.child('slow', _child_slow, data)
    join_child = g.child('join_child', _child_ok, data, waits_for=perennial.QuorumOf(2, one, two, slow))
    return g.end(output=join_child, completes_when=perennial.AllOf(join_child))


@_graph('ch_parent_task_fails_child_skipped')
def _parent_task_fails_child_skipped(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    failed = g.task('failed', fail_task, data)
    child = g.child('child', _child_ok, data, waits_for=perennial.AllOf(failed))
    return g.end(output=child, completes_when=perennial.AllOf(child))


@_graph('ch_parent_child_fails_task_skipped')
def _parent_child_fails_task_skipped(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    child = g.child('child', _child_fail, data)
    after = g.task('after', ok_task, data, waits_for=perennial.AllOf(child))
    return g.end(output=after, completes_when=perennial.AllOf(after))


@_graph('ch_parent_skip_chain')
def _parent_skip_chain(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    failed = g.task('failed', fail_task, data)
    first_child = g.child('first_child', _child_ok, data, waits_for=perennial.AllOf(failed))
    middle = g.task('middle', ok_task, data, waits_for=perennial.AllOf(first_child))
    last_child = g.child('last_child', _child_ok, data, waits_for=perennial.AllOf(middle))
    return g.end(output=last_child, completes_when=perennial.AllOf(last_child))


@_graph('ch_parent_cancel_before_child_starts', deadline=timedelta(hours=3))
def _parent_cancel_before_child_starts(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    gate = g.sleep('gate', timedelta(hours=1))
    child = g.child('child', _child_ok, data, waits_for=perennial.AllOf(gate))
    return g.end(output=child, completes_when=perennial.AllOf(child))


@_graph('ch_parent_with_a_slow_child', deadline=timedelta(hours=3))
def _parent_with_a_slow_child(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    child = g.child('child', _child_slow, data)
    return g.end(output=child, completes_when=perennial.AllOf(child))


@_graph('ch_parent_optional_child_fails')
def _parent_optional_child_fails(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    required = g.task('required', ok_task, data)
    optional = g.child('optional', _child_fail, data)
    return g.end(output=required, completes_when=perennial.AllOf(required, optional.ended()))


@_graph('ch_parent_any_of_two_cases')
def _parent_any_of_two_cases(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    case_one = g.child('case_one', _child_fail, data)
    case_two = g.child('case_two', _child_ok, data)
    winner = g.task('winner', ok_task, data, waits_for=perennial.AnyOf(case_one, case_two))
    return g.end(output=winner, completes_when=perennial.AllOf(winner))


@_graph('ch_parent_required_task_required_child_optional_child')
def _parent_mixed(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    required_task = g.task('required_task', ok_task, data)
    required_child = g.child('required_child', _child_ok, Num(n=5))
    optional_child = g.child('optional_child', _child_fail, data)
    return g.end(
        output=required_task,
        completes_when=perennial.AllOf(required_task, required_child, optional_child.ended()),
    )


@_graph('ch_parent_every_required_child_fails')
def _parent_every_required_child_fails(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    first = g.child('first', _child_fail, data)
    second = g.child('second', _child_fail, data)
    sink = g.task('sink', ok_task, data, waits_for=perennial.AllOf(first, second))
    return g.end(output=sink, completes_when=perennial.AllOf(sink))


@_graph('ch_parent_deep_optional')
def _parent_deep_optional(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    required = g.task('required', ok_task, data)
    optional_child = g.child('optional_child', _child_with_failed_optional_grandchild, data)
    return g.end(output=required, completes_when=perennial.AllOf(required, optional_child.ended()))


@_graph('ch_parent_deep_mixed')
def _parent_deep_mixed(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    required_child = g.child('required_child', _child_ok, Num(n=5))
    failed = g.task('failed', fail_task, data)
    reader = g.child(
        'reader_child',
        _child_reads_error,
        ErrorText(outcome=failed.outcome()),
        waits_for=perennial.AllOf(failed.ended()),
    )
    optional_child = g.child('optional_child', _child_with_failed_optional_grandchild, data)
    return g.end(
        output=required_child,
        completes_when=perennial.AllOf(required_child, reader, failed.ended(), optional_child.ended()),
    )


_GRAPHS = (
    _child_ok, _child_fail, _child_slow, _child_shards, _child_reads_error, _child_with_failed_optional_grandchild,
    _child_of_a_failing_child, _parent_reads_child, _parent_required_task_and_failed_child, _parent_two_children,
    _parent_grandchild_fails, _parent_runtime_built_child, _parent_child_reads_failed_task, _parent_child_after_a_required_failure, _parent_any_child_all_fail,
    _parent_quorum_met, _parent_quorum_unmet, _parent_quorum_impossible_while_a_parent_runs,
    _parent_task_fails_child_skipped, _parent_child_fails_task_skipped, _parent_skip_chain,
    _parent_cancel_before_child_starts, _parent_with_a_slow_child, _parent_optional_child_fails,
    _parent_any_of_two_cases, _parent_mixed, _parent_every_required_child_fails, _parent_deep_optional,
    _parent_deep_mixed,
)
DEFINITIONS = perennial.Definitions(tasks=FLOW_TASKS, workflows=_GRAPHS)


async def _run[T](db_url: str, graph: perennial.Graph[Num, T], value: Num) -> tuple[perennial.TestRuntime, perennial.GraphRunRef[Num, T]]:
    runtime = await open_runtime(DEFINITIONS, db_url)
    run = await start_graph(runtime, graph, value)
    await run_idle(runtime)
    return runtime, run


def _failed_child_end[T](
    outcome: perennial.sets.GraphChildNodeOutcome[T] | perennial.sets.GraphWaitOutcome[T] | perennial.GraphStepReadEnd | perennial.SubjectNotEnded,
) -> bool:
    return isinstance(outcome, perennial.NotCompleted) and isinstance(outcome.reason, perennial.EndJoinNotMet)


def _child_run_id(facts: perennial.StepFacts) -> perennial.WorkflowRunId:
    assert isinstance(facts, perennial.StepEnded), facts
    assert isinstance(facts.run, perennial.StepHasRun), facts
    assert isinstance(facts.run.run_id, perennial.WorkflowRunId), facts
    return facts.run.run_id


def _has_no_child_run(facts: perennial.StepFacts) -> bool:
    return isinstance(facts, perennial.StepSkipped)


async def _child_end(runtime: perennial.TestRuntime, child_run: perennial.WorkflowRunId
) -> perennial.sets.GraphWaitOutcome[perennial.EncodedValue]:
    ref = await runtime.app.workflow_run(child_run)
    assert isinstance(ref, perennial.Found), ref
    assert isinstance(ref.value, perennial.GraphRunRef), ref
    return await runtime.app.wait(ref.value, max_wait=timedelta(seconds=5))


def _completed_text(end: perennial.sets.GraphWaitOutcome[perennial.EncodedValue]) -> str:
    """The stored text of the value of a completed run that a ref made from a run id reads (values stay encoded)."""
    assert isinstance(end, perennial.Completed), end
    assert isinstance(end.value, perennial.EncodedValue), end
    return end.value.text


def _is_failed_parent[T](end: perennial.sets.GraphChildNodeOutcome[T] | perennial.sets.GraphWaitOutcome[T]) -> bool:
    return isinstance(end, perennial.NotCompleted) and isinstance(end.reason, perennial.EndJoinNotMet)


# --- values and reads ---------------------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_later_task_reads_the_value_of_a_completed_child_and_the_child_step_shows_its_run(db_url: str) -> None:
    runtime, run = await _run(db_url, _parent_reads_child, Num(n=4))
    async with runtime:
        end = await end_of(runtime, run)
        child = await node_of(runtime, run, 'child', _child_ok)
        later = await node_of(runtime, run, 'later', ok_task)
        child_end = await _child_end(runtime, _child_run_id(child.facts))
    assert end == perennial.Completed(4)
    assert is_completed_step(child.facts) and child.outcome == perennial.Completed(4)
    assert later.outcome == perennial.Completed(4)
    assert _completed_text(child_end) == '4'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_child_that_is_built_from_its_input_completes_every_shard_node_and_the_total_node(db_url: str) -> None:
    runtime, run = await _run(db_url, _parent_runtime_built_child, Num(n=3))
    async with runtime:
        end = await end_of(runtime, run)
        shards_step = await node_of(runtime, run, 'shards', _child_shards)
        child_run = _child_run_id(shards_step.facts)
        child_ref = await runtime.app.workflow_run(child_run)
        assert isinstance(child_ref, perennial.Found), child_ref
        assert isinstance(child_ref.value, perennial.GraphRunRef), child_ref
        shard_steps = [await node_of(runtime, child_ref.value, f'shard_{i}', ok_task) for i in range(3)]
        total = await node_of(runtime, child_ref.value, 'total', sum_task)
    assert end == perennial.Completed(6)
    assert [step.outcome for step in shard_steps] == [perennial.Completed(1), perennial.Completed(2), perennial.Completed(3)]
    assert total.outcome == perennial.Completed(6)
    assert all(is_completed_step(step.facts) for step in (*shard_steps, total))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_read_by_the_run_id_alone_lists_the_child_step_as_completed_with_its_child_run_and_value(
    db_url: str,
) -> None:
    runtime, run = await _run(db_url, _parent_reads_child, Num(n=4))
    async with runtime:
        parent_ref = await runtime.app.workflow_run(run.id)
        assert isinstance(parent_ref, perennial.Found), parent_ref
        assert isinstance(parent_ref.value, perennial.GraphRunRef), parent_ref
        steps = await runtime.app.steps(parent_ref.value, page_size=10)
        assert isinstance(steps, perennial.Found), steps
        child_facts = next(step for step in steps.value.items if step.node == 'child')
        child_value = await node_of(runtime, parent_ref.value, 'child', _child_ok)
    assert is_completed_step(child_facts)
    child_run = _child_run_id(child_facts)
    assert child_value.outcome == perennial.Completed(4)
    assert str(child_run.to_text()).startswith('wr_')


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_read_of_a_completed_child_step_through_a_ref_made_from_the_run_id_gives_its_value(db_url: str) -> None:
    runtime, run = await _run(db_url, _parent_reads_child, Num(n=7))
    async with runtime:
        parent_ref = await runtime.app.workflow_run(run.id)
        assert isinstance(parent_ref, perennial.Found), parent_ref
        assert isinstance(parent_ref.value, perennial.GraphRunRef), parent_ref
        child = await node_of(runtime, parent_ref.value, 'child', _child_ok)
    assert is_completed_step(child.facts)
    assert child.outcome == perennial.Completed(7)


# --- failure and policy -------------------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_graph_completes_when_its_required_task_succeeds_and_the_result_of_a_failed_child_stays_stored(
    db_url: str,
) -> None:
    runtime, run = await _run(db_url, _parent_required_task_and_failed_child, Num(n=3))
    async with runtime:
        end = await end_of(runtime, run)
        failed = await node_of(runtime, run, 'failed_child', _child_fail)
        child_end = await _child_end(runtime, _child_run_id(failed.facts))
    assert end == perennial.Completed(3)
    assert is_failed_step(failed.facts)
    assert _failed_child_end(failed.outcome) and _failed_child_end(child_end)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_two_children_run_together_one_completes_with_its_value_one_fails_and_the_parent_completes(
    db_url: str,
) -> None:
    runtime, run = await _run(db_url, _parent_two_children, Num(n=2))
    async with runtime:
        end = await end_of(runtime, run)
        good = await node_of(runtime, run, 'good_child', _child_ok)
        bad = await node_of(runtime, run, 'bad_child', _child_fail)
        state = await run_state_of(runtime, run)
    assert end == perennial.Completed(9)
    assert state == perennial.RunEnded(perennial.RunEndKind.COMPLETED)
    assert good.outcome == perennial.Completed(2) and is_completed_step(good.facts)
    assert is_failed_step(bad.facts) and _failed_child_end(bad.outcome)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_failure_in_a_nested_child_fails_every_parent_and_each_step_names_its_own_child_run(db_url: str) -> None:
    runtime, run = await _run(db_url, _parent_grandchild_fails, Num(n=2))
    async with runtime:
        end = await end_of(runtime, run)
        child_step = await node_of(runtime, run, 'child', _child_of_a_failing_child)
        child_run = _child_run_id(child_step.facts)
        child_ref = await runtime.app.workflow_run(child_run)
        assert isinstance(child_ref, perennial.Found), child_ref
        assert isinstance(child_ref.value, perennial.GraphRunRef), child_ref
        child_end = await runtime.app.wait(child_ref.value, max_wait=timedelta(seconds=5))
        grandchild_step = await node_of(runtime, child_ref.value, 'grandchild', _child_fail)
        grandchild_run = _child_run_id(grandchild_step.facts)
        grandchild_end = await _child_end(runtime, grandchild_run)
    assert _is_failed_parent(end) and _is_failed_parent(child_end) and _is_failed_parent(grandchild_end)
    assert is_failed_step(child_step.facts) and is_failed_step(grandchild_step.facts)
    assert len({run.id, child_run, grandchild_run}) == 3


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_child_that_may_start_after_a_failed_task_receives_the_error_of_that_task_as_its_input(db_url: str) -> None:
    runtime, run = await _run(db_url, _parent_child_reads_failed_task, Num(n=4))
    async with runtime:
        child = await node_of(runtime, run, 'reader_child', _child_reads_error)
        failed = await node_of(runtime, run, 'failed', fail_task)
    assert is_failed_step(failed.facts)
    assert is_completed_step(child.facts)
    assert child.outcome == perennial.Completed('error:failed:4')


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_child_that_may_start_after_a_failed_required_task_does_not_run_because_the_graph_ends_at_once(
    db_url: str,
) -> None:
    runtime, run = await _run(db_url, _parent_child_after_a_required_failure, Num(n=4))
    async with runtime:
        end = await end_of(runtime, run)
        state = await run_state_of(runtime, run)
        child = await node_of(runtime, run, 'reader_child', _child_reads_error)
    assert _is_failed_parent(end) and state == perennial.RunEnded(perennial.RunEndKind.FAILED)
    assert is_skipped_step(child.facts), child.facts


# --- joins over children ------------------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_any_join_child_is_skipped_and_starts_no_run_when_every_parent_failed_and_the_graph_fails(
    db_url: str,
) -> None:
    runtime, run = await _run(db_url, _parent_any_child_all_fail, Num(n=1))
    async with runtime:
        end = await end_of(runtime, run)
        state = await run_state_of(runtime, run)
        child = await node_of(runtime, run, 'child', _child_ok)
    assert _is_failed_parent(end) and state == perennial.RunEnded(perennial.RunEndKind.FAILED)
    assert _has_no_child_run(child.facts)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_quorum_of_children_is_met_by_two_successes_while_a_third_fails_and_the_graph_completes(db_url: str) -> None:
    runtime, run = await _run(db_url, _parent_quorum_met, Num(n=5))
    async with runtime:
        end = await end_of(runtime, run)
        one = await node_of(runtime, run, 'one', _child_ok)
        two = await node_of(runtime, run, 'two', _child_ok)
        three = await node_of(runtime, run, 'three', _child_fail)
        join_child = await node_of(runtime, run, 'join_child', _child_ok)
    assert end == perennial.Completed(5)
    assert is_completed_step(one.facts) and is_completed_step(two.facts)
    assert is_failed_step(three.facts)
    assert is_completed_step(join_child.facts) and join_child.outcome == perennial.Completed(5)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_quorum_of_children_that_is_not_met_skips_the_join_child_and_the_graph_fails(db_url: str) -> None:
    runtime, run = await _run(db_url, _parent_quorum_unmet, Num(n=5))
    async with runtime:
        end = await end_of(runtime, run)
        state = await run_state_of(runtime, run)
        one = await node_of(runtime, run, 'one', _child_ok)
        join_child = await node_of(runtime, run, 'join_child', _child_ok)
    assert _is_failed_parent(end) and state == perennial.RunEnded(perennial.RunEndKind.FAILED)
    assert is_completed_step(one.facts)
    assert _has_no_child_run(join_child.facts)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_quorum_that_can_no_longer_be_met_skips_its_child_while_a_slow_parent_is_open_and_the_graph_fails(
    db_url: str,
) -> None:
    runtime, run = await _run(db_url, _parent_quorum_impossible_while_a_parent_runs, Num(n=5))
    async with runtime:
        end = await end_of(runtime, run)
        state = await run_state_of(runtime, run)
        join_child = await node_of(runtime, run, 'join_child', _child_ok)
        slow = await node_of(runtime, run, 'slow', _child_slow)
    assert _is_failed_parent(end) and state == perennial.RunEnded(perennial.RunEndKind.FAILED)
    assert _has_no_child_run(join_child.facts)
    assert isinstance(slow.facts, perennial.StepEnded), slow.facts
    assert slow.facts.end is perennial.RunEndKind.CANCELLED


# --- skips --------------------------------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_failed_task_skips_the_child_that_needs_it_and_the_graph_fails(db_url: str) -> None:
    runtime, run = await _run(db_url, _parent_task_fails_child_skipped, Num(n=1))
    async with runtime:
        end = await end_of(runtime, run)
        state = await run_state_of(runtime, run)
        child = await node_of(runtime, run, 'child', _child_ok)
    assert _is_failed_parent(end) and state == perennial.RunEnded(perennial.RunEndKind.FAILED)
    assert _has_no_child_run(child.facts)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_failed_child_skips_the_task_that_needs_it_and_the_graph_fails(db_url: str) -> None:
    runtime, run = await _run(db_url, _parent_child_fails_task_skipped, Num(n=1))
    async with runtime:
        end = await end_of(runtime, run)
        state = await run_state_of(runtime, run)
        after = await node_of(runtime, run, 'after', ok_task)
    assert _is_failed_parent(end) and state == perennial.RunEnded(perennial.RunEndKind.FAILED)
    assert is_skipped_step(after.facts)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_failed_task_skips_the_child_after_it_the_task_after_that_child_and_the_next_child_and_the_graph_fails(
    db_url: str,
) -> None:
    runtime, run = await _run(db_url, _parent_skip_chain, Num(n=1))
    async with runtime:
        end = await end_of(runtime, run)
        state = await run_state_of(runtime, run)
        first_child = await node_of(runtime, run, 'first_child', _child_ok)
        middle = await node_of(runtime, run, 'middle', ok_task)
        last_child = await node_of(runtime, run, 'last_child', _child_ok)
    assert _is_failed_parent(end) and state == perennial.RunEnded(perennial.RunEndKind.FAILED)
    assert _has_no_child_run(first_child.facts) and is_skipped_step(middle.facts) and _has_no_child_run(last_child.facts)


# --- cancel and pause ---------------------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_cancel_before_a_child_starts_skips_the_child_makes_no_child_run_and_cancels_the_graph(db_url: str) -> None:
    runtime, run = await _run(db_url, _parent_cancel_before_child_starts, Num(n=1))
    async with runtime:
        cancelled = await runtime.app.cancel(
            run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='cancel before the child starts'
        )
        await run_idle(runtime)
        state = await run_state_of(runtime, run)
        child = await node_of(runtime, run, 'child', _child_ok)
    assert isinstance(cancelled, perennial.Applied), cancelled
    assert state == perennial.RunEnded(perennial.RunEndKind.CANCELLED)
    assert _has_no_child_run(child.facts)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_cancel_of_a_completed_graph_leaves_it_completed_with_the_same_result(db_url: str) -> None:
    runtime, run = await _run(db_url, _parent_reads_child, Num(n=4))
    async with runtime:
        before = await end_of(runtime, run)
        cancelled = await runtime.app.cancel(
            run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='too late'
        )
        after = await end_of(runtime, run)
        state = await run_state_of(runtime, run)
    assert before == perennial.Completed(4) and after == perennial.Completed(4)
    assert not isinstance(cancelled, perennial.Applied), cancelled
    assert state == perennial.RunEnded(perennial.RunEndKind.COMPLETED)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_cancel_of_a_paused_parent_cancels_the_parent_and_its_open_child(db_url: str) -> None:
    runtime, run = await _run(db_url, _parent_with_a_slow_child, Num(n=1))
    async with runtime:
        child_before = await node_of(runtime, run, 'child', _child_slow)
        assert isinstance(child_before.facts, perennial.StepOpen), child_before.facts
        assert isinstance(child_before.facts.run, perennial.StepHasRun), child_before.facts
        child_run = child_before.facts.run.run_id
        assert isinstance(child_run, perennial.WorkflowRunId)
        paused = await runtime.app.pause(run, reason='pause the parent')
        await run_idle(runtime)
        assert isinstance(paused, perennial.Applied), paused
        assert (await run_state_of(runtime, run)).__class__ is perennial.WorkflowRunPaused
        cancelled = await runtime.app.cancel(
            run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='cancel the paused parent'
        )
        await run_idle(runtime)
        parent_state = await run_state_of(runtime, run)
        child_ref = await runtime.app.workflow_run(child_run)
        assert isinstance(child_ref, perennial.Found), child_ref
        child_state = await run_state_of(runtime, child_ref.value)
    assert isinstance(cancelled, perennial.Applied), cancelled
    assert parent_state == perennial.RunEnded(perennial.RunEndKind.CANCELLED)
    assert child_state == perennial.RunEnded(perennial.RunEndKind.CANCELLED)


# --- policy over children -----------------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_graph_completes_when_an_optional_child_fails_and_that_child_stays_failed(db_url: str) -> None:
    runtime, run = await _run(db_url, _parent_optional_child_fails, Num(n=3))
    async with runtime:
        end = await end_of(runtime, run)
        optional = await node_of(runtime, run, 'optional', _child_fail)
    assert end == perennial.Completed(3)
    assert is_failed_step(optional.facts) and _failed_child_end(optional.outcome)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_graph_completes_when_one_case_of_an_any_rule_is_met_the_failed_case_child_stays_failed(db_url: str) -> None:
    runtime, run = await _run(db_url, _parent_any_of_two_cases, Num(n=3))
    async with runtime:
        end = await end_of(runtime, run)
        case_one = await node_of(runtime, run, 'case_one', _child_fail)
        case_two = await node_of(runtime, run, 'case_two', _child_ok)
    assert end == perennial.Completed(3)
    assert is_failed_step(case_one.facts)
    assert is_completed_step(case_two.facts) and case_two.outcome == perennial.Completed(3)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_result_is_the_value_of_the_required_task_the_required_child_keeps_its_value_and_the_optional_child_its_failure(
    db_url: str,
) -> None:
    runtime, run = await _run(db_url, _parent_mixed, Num(n=3))
    async with runtime:
        end = await end_of(runtime, run)
        required_child = await node_of(runtime, run, 'required_child', _child_ok)
        optional_child = await node_of(runtime, run, 'optional_child', _child_fail)
    assert end == perennial.Completed(3)
    assert required_child.outcome == perennial.Completed(5)
    assert _failed_child_end(optional_child.outcome)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_graph_fails_when_required_children_fail_each_ended_child_keeps_its_own_run_and_its_failure_or_its_cancel(
    db_url: str,
) -> None:
    runtime, run = await _run(db_url, _parent_every_required_child_fails, Num(n=1))
    async with runtime:
        end = await end_of(runtime, run)
        steps = [await node_of(runtime, run, node, _child_fail) for node in ('first', 'second')]
        child_ends = [await _child_end(runtime, _child_run_id(step.facts)) for step in steps]
    assert _is_failed_parent(end)
    # The first failed child ends the graph at once; a sibling child that is still open is cancelled by its parent.
    assert any(is_failed_step(step.facts) for step in steps)
    for step, child_end in zip(steps, child_ends, strict=True):
        assert isinstance(step.facts, perennial.StepEnded), step.facts
        if step.facts.end is perennial.RunEndKind.FAILED:
            assert _failed_child_end(child_end) and _failed_child_end(step.outcome)
        else:
            assert step.facts.end is perennial.RunEndKind.CANCELLED
            assert isinstance(child_end, perennial.NotCompleted) and isinstance(child_end.reason, perennial.Cancelled)
    assert _child_run_id(steps[0].facts) != _child_run_id(steps[1].facts)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_graph_completes_with_its_required_task_value_and_a_failed_optional_child_stays_stored_two_levels_down(
    db_url: str,
) -> None:
    runtime, run = await _run(db_url, _parent_deep_optional, Num(n=3))
    async with runtime:
        end = await end_of(runtime, run)
        required = await node_of(runtime, run, 'required', ok_task)
        optional_child = await node_of(runtime, run, 'optional_child', _child_with_failed_optional_grandchild)
        child_ref = await runtime.app.workflow_run(_child_run_id(optional_child.facts))
        assert isinstance(child_ref, perennial.Found), child_ref
        assert isinstance(child_ref.value, perennial.GraphRunRef), child_ref
        grandchild = await node_of(runtime, child_ref.value, 'optional_grandchild', _child_fail)
    assert end == perennial.Completed(3)
    assert required.outcome == perennial.Completed(3)
    assert is_completed_step(optional_child.facts)
    assert is_failed_step(grandchild.facts) and _failed_child_end(grandchild.outcome)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_mixed_paths_keep_the_required_child_value_pass_the_failed_task_error_to_a_child_and_keep_a_failed_nested_child(
    db_url: str,
) -> None:
    runtime, run = await _run(db_url, _parent_deep_mixed, Num(n=3))
    async with runtime:
        end = await end_of(runtime, run)
        required_child = await node_of(runtime, run, 'required_child', _child_ok)
        reader = await node_of(runtime, run, 'reader_child', _child_reads_error)
        optional_child = await node_of(runtime, run, 'optional_child', _child_with_failed_optional_grandchild)
        nested = await runtime.app.workflow_run(_child_run_id(optional_child.facts))
        assert isinstance(nested, perennial.Found), nested
        assert isinstance(nested.value, perennial.GraphRunRef), nested
        grandchild = await node_of(runtime, nested.value, 'optional_grandchild', _child_fail)
    assert end == perennial.Completed(5)
    assert required_child.outcome == perennial.Completed(5)
    assert reader.outcome == perennial.Completed('error:failed:3')
    assert is_failed_step(grandchild.facts)
