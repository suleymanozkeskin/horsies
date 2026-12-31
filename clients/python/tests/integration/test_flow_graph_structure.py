# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""Graph shapes on the test runtime: order, fan-out, fan-in, failure cascades, joins, and the end rule `completes_when`.

Each test reads the graph through `app.wait`, `app.state`, `app.steps` and `app.step` and through the attempt times of
the runs that the nodes made.
"""

from __future__ import annotations

from datetime import timedelta

import pytest

import perennial
from tests.flow_support import (
    FLOW_TASKS,
    FlowError,
    Num,
    Nums,
    ErrorText,
    attempt_times_of_step,
    end_of,
    error_text_task,
    fail_task,
    is_completed_step,
    is_failed_step,
    is_open_step,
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
    'gs_linear',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _linear(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    first = g.task('first', ok_task, data)
    second = g.task('second', ok_task, Num(first.value()), waits_for=perennial.AllOf(first))
    third = g.task('third', ok_task, Num(second.value()), waits_for=perennial.AllOf(second))
    return g.end(output=third, completes_when=perennial.AllOf(third))


@perennial.graph(
    'gs_linear_fail_mid',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _linear_fail_mid(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    first = g.task('first', ok_task, data)
    second = g.task('second', fail_task, Num(first.value()), waits_for=perennial.AllOf(first))
    third = g.task('third', ok_task, Num(second.value()), waits_for=perennial.AllOf(second))
    return g.end(output=third, completes_when=perennial.AllOf(third))


@perennial.graph(
    'gs_single',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _single(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    only = g.task('only', ok_task, data)
    return g.end(output=only, completes_when=perennial.AllOf(only))


@perennial.graph(
    'gs_fan_out',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _fan_out(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    root = g.task('root', ok_task, data)
    branches = [
        g.task(f'branch_{i}', ok_task, Num(root.value()), waits_for=perennial.AllOf(root)) for i in range(3)
    ]
    return g.end(output=branches[0], completes_when=perennial.AllOf(*branches))


@perennial.graph(
    'gs_fan_out_one_fails',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _fan_out_one_fails(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    root = g.task('root', ok_task, data)
    pause = g.sleep('pause', timedelta(minutes=5), waits_for=perennial.AllOf(root))
    bad = g.task('bad', fail_task, Num(0), waits_for=perennial.AllOf(pause))
    good_1 = g.task('good_1', ok_task, Num(root.value()), waits_for=perennial.AllOf(root))
    good_2 = g.task('good_2', ok_task, Num(root.value()), waits_for=perennial.AllOf(root))
    return g.end(output=good_1, completes_when=perennial.AllOf(bad, good_1, good_2))


@perennial.graph(
    'gs_fan_in_one_fails',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _fan_in_one_fails(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    pause = g.sleep('pause', timedelta(minutes=5))
    bad = g.task('bad', fail_task, data, waits_for=perennial.AllOf(pause))
    good_1 = g.task('good_1', ok_task, data)
    good_2 = g.task('good_2', ok_task, data)
    join = g.task(
        'join',
        sum_task,
        Nums(values=perennial.values_of([bad, good_1, good_2])),
        waits_for=perennial.AllOf(bad, good_1, good_2),
    )
    return g.end(output=join, completes_when=perennial.AllOf(join))


@perennial.graph(
    'gs_seven_node_dag',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _seven_node_dag(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    a = g.task('a', ok_task, data)
    b = g.task('b', ok_task, Num(a.value()), waits_for=perennial.AllOf(a))
    c = g.task('c', ok_task, Num(a.value()), waits_for=perennial.AllOf(a))
    d = g.task('d', ok_task, Num(a.value()), waits_for=perennial.AllOf(a))
    e = g.task('e', sum_task, Nums(values=perennial.values_of([b, c])), waits_for=perennial.AllOf(b, c))
    f = g.task('f', sum_task, Nums(values=perennial.values_of([c, d])), waits_for=perennial.AllOf(c, d))
    last = g.task('g', sum_task, Nums(values=perennial.values_of([e, f])), waits_for=perennial.AllOf(e, f))
    return g.end(output=last, completes_when=perennial.AllOf(last))


@perennial.graph(
    'gs_deadline_ahead',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _deadline_ahead(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    only = g.task('only', ok_task, data, start_by=perennial.FirstAttempt(timedelta(seconds=60)))
    return g.end(output=only, completes_when=perennial.AllOf(only))


@perennial.graph(
    'gs_required_and_optional',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _required_and_optional(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    required = g.task('required', ok_task, data)
    optional = g.task('optional', fail_task, data)
    return g.end(output=required, completes_when=perennial.AllOf(required, optional.ended()))


@perennial.graph(
    'gs_required_fails',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _required_fails(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    pause = g.sleep('pause', timedelta(minutes=5))
    required = g.task('required', fail_task, data, waits_for=perennial.AllOf(pause))
    other = g.task('other', ok_task, data)
    return g.end(output=other, completes_when=perennial.AllOf(required, other))


@perennial.graph(
    'gs_two_cases',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _two_cases(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    case_one = g.task('case_one', fail_task, data)
    case_two = g.task('case_two', ok_task, data)
    winner = g.task('winner', ok_task, data, waits_for=perennial.AnyOf(case_one, case_two))
    return g.end(output=winner, completes_when=perennial.AllOf(winner))


@perennial.graph(
    'gs_any_all_fail',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _any_all_fail(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    one = g.task('one', fail_task, data)
    two = g.task('two', fail_task, data)
    gate = g.task('gate', ok_task, data, waits_for=perennial.AnyOf(one, two))
    return g.end(output=gate, completes_when=perennial.AllOf(gate))


@perennial.graph(
    'gs_quorum_impossible',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _quorum_impossible(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    pause = g.sleep('pause', timedelta(minutes=5))
    one = g.task('one', fail_task, data, waits_for=perennial.AllOf(pause))
    two = g.task('two', fail_task, data, waits_for=perennial.AllOf(pause))
    three = g.task('three', ok_task, data)
    gate = g.task('gate', ok_task, data, waits_for=perennial.QuorumOf(2, one, two, three))
    return g.end(output=gate, completes_when=perennial.AllOf(gate))


@perennial.graph(
    'gs_value_of_a_parent_the_join_does_not_require',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _value_of_a_parent_the_join_does_not_require(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    fast = g.task('fast', ok_task, data)
    slow = g.task('slow', ok_task, Num(7))
    reader = g.task('reader', ok_task, Num(slow.value()), waits_for=perennial.AnyOf(fast, slow))
    return g.end(output=reader, completes_when=perennial.AllOf(reader))


@perennial.graph(
    'gs_value_of_a_parent_the_quorum_does_not_require',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _value_of_a_parent_the_quorum_does_not_require(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    one = g.task('one', ok_task, data)
    two = g.task('two', ok_task, data)
    slow = g.task('slow', ok_task, Num(7))
    reader = g.task('reader', ok_task, Num(slow.value()), waits_for=perennial.QuorumOf(2, one, two, slow))
    return g.end(output=reader, completes_when=perennial.AllOf(reader))


@perennial.graph(
    'gs_value_of_a_slow_parent_that_the_join_requires',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _value_of_a_slow_parent_that_the_join_requires(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    fast = g.task('fast', ok_task, data)
    pause = g.sleep('pause', timedelta(minutes=10))
    slow = g.task('slow', ok_task, Num(7), waits_for=perennial.AllOf(pause))
    reader = g.task('reader', ok_task, Num(slow.value()), waits_for=perennial.AllOf(fast, slow))
    return g.end(output=reader, completes_when=perennial.AllOf(reader))


@perennial.graph(
    'gs_any_reads_outcome_of_an_unended_member',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _any_reads_outcome_of_an_unended_member(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[str]:
    fast = g.task('fast', ok_task, data)
    pause = g.sleep('pause', timedelta(minutes=10))
    slow = g.task('slow', ok_task, Num(7), waits_for=perennial.AllOf(pause))
    reader = g.task(
        'reader',
        error_text_task,
        ErrorText(outcome=slow.outcome()),
        waits_for=perennial.AnyOf(fast, slow),
    )
    return g.end(output=reader, completes_when=perennial.AllOf(reader))


_GRAPHS = (
    _linear, _linear_fail_mid, _single, _fan_out, _fan_out_one_fails, _fan_in_one_fails, _seven_node_dag,
    _deadline_ahead, _required_and_optional, _required_fails, _two_cases, _any_all_fail, _quorum_impossible,
    _value_of_a_slow_parent_that_the_join_requires, _any_reads_outcome_of_an_unended_member,
)
DEFINITIONS = perennial.Definitions(tasks=FLOW_TASKS, workflows=_GRAPHS)


async def _run[In, T](
    db_url: str, graph: perennial.Graph[In, T], value: In, *, then_after: timedelta | None = None
) -> tuple[perennial.TestRuntime, perennial.GraphRunRef[In, T]]:
    """Runs the graph until idle; with `then_after`, moves the clock by it and runs until idle again."""
    runtime = await open_runtime(DEFINITIONS, db_url)
    run = await start_graph(runtime, graph, value)
    await run_idle(runtime)
    if then_after is not None:
        assert isinstance(await runtime.clock.advance(then_after), perennial.Ok)
        await run_idle(runtime)
    return runtime, run


# --- order and facts of a chain -----------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_three_tasks_of_a_chain_run_in_order_and_each_starts_after_the_one_before_has_completed(db_url: str) -> None:
    runtime, run = await _run(db_url, _linear, Num(n=5))
    async with runtime:
        assert await end_of(runtime, run) == perennial.Completed(5)
        steps = [await node_of(runtime, run, node, ok_task) for node in ('first', 'second', 'third')]
        times = [await attempt_times_of_step(runtime, step.facts) for step in steps]
    assert all(is_completed_step(step.facts) for step in steps)
    assert times[1][0] > times[0][1], times
    assert times[2][0] > times[1][1], times


@pytest.mark.integration
@pytest.mark.asyncio
async def test_each_task_of_a_completed_chain_has_a_start_time_and_a_completion_time(db_url: str) -> None:
    runtime, run = await _run(db_url, _linear, Num(n=5))
    async with runtime:
        steps = [await node_of(runtime, run, node, ok_task) for node in ('first', 'second', 'third')]
        for step in steps:
            began_at, ended_at = await attempt_times_of_step(runtime, step.facts)
            assert began_at <= ended_at
            assert isinstance(step.facts, perennial.StepEnded)
            assert step.outcome == perennial.Completed(5)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_graph_of_one_task_completes_with_the_value_of_that_task(db_url: str) -> None:
    runtime, run = await _run(db_url, _single, Num(n=9))
    async with runtime:
        assert await end_of(runtime, run) == perennial.Completed(9)
        only = await node_of(runtime, run, 'only', ok_task)
    assert only.outcome == perennial.Completed(9)
    assert is_completed_step(only.facts)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_fan_out_completes_and_every_branch_node_holds_the_value_of_its_task(db_url: str) -> None:
    runtime, run = await _run(db_url, _fan_out, Num(n=4))
    async with runtime:
        assert await end_of(runtime, run) == perennial.Completed(4)
        branches = [await node_of(runtime, run, f'branch_{i}', ok_task) for i in range(3)]
        root = await node_of(runtime, run, 'root', ok_task)
        root_times = await attempt_times_of_step(runtime, root.facts)
        branch_times = [await attempt_times_of_step(runtime, branch.facts) for branch in branches]
    assert [branch.outcome for branch in branches] == [perennial.Completed(4)] * 3
    assert all(began_at > root_times[1] for began_at, _ in branch_times), (root_times, branch_times)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_graph_of_seven_nodes_starts_each_join_only_after_its_own_parents_have_completed(db_url: str) -> None:
    runtime, run = await _run(db_url, _seven_node_dag, Num(n=1))
    async with runtime:
        # b = c = d = 1; e = b + c = 2; f = c + d = 2; g = e + f = 4.
        assert await end_of(runtime, run) == perennial.Completed(4)
        times = {}
        for node in 'abcdefg':
            step = await node_of(runtime, run, node, ok_task if node in 'abcd' else sum_task)
            assert is_completed_step(step.facts), (node, step.facts)
            times[node] = await attempt_times_of_step(runtime, step.facts)
    for child in 'bcd':
        assert times[child][0] > times['a'][1], child
    for join, parents in (('e', 'bc'), ('f', 'cd'), ('g', 'ef')):
        for parent in parents:
            assert times[join][0] > times[parent][1], (join, parent)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_with_a_deadline_that_is_still_ahead_runs_and_the_graph_completes(db_url: str) -> None:
    runtime, run = await _run(db_url, _deadline_ahead, Num(n=3))
    async with runtime:
        assert await end_of(runtime, run) == perennial.Completed(3)
        only = await node_of(runtime, run, 'only', ok_task)
        assert is_completed_step(only.facts)
        assert isinstance(only.facts, (perennial.StepEnded, perennial.StepOpen)), only.facts
        assert isinstance(only.facts.run, perennial.StepHasRun)
        task_run = only.facts.run.run_id
        assert isinstance(task_run, perennial.TaskRunId)
        state = await runtime.app.state(perennial.TaskRunRef.of_id(task_run))
    assert isinstance(state, perennial.Found), state
    assert state.value.start_by is not None


# --- failure ------------------------------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_failure_in_the_middle_of_a_chain_fails_the_graph_keeps_the_first_task_and_skips_the_third_unstarted(
    db_url: str,
) -> None:
    runtime, run = await _run(db_url, _linear_fail_mid, Num(n=2))
    async with runtime:
        end = await end_of(runtime, run)
        state = await run_state_of(runtime, run)
        first = await node_of(runtime, run, 'first', ok_task)
        second = await node_of(runtime, run, 'second', fail_task)
        third = await node_of(runtime, run, 'third', ok_task)
    assert isinstance(end, perennial.NotCompleted) and isinstance(end.reason, perennial.EndJoinNotMet), end
    assert state == perennial.RunEnded(perennial.RunEndKind.FAILED)
    assert is_completed_step(first.facts) and first.outcome == perennial.Completed(2)
    assert is_failed_step(second.facts) and second.outcome == FlowError(why='failed:2')
    assert is_skipped_step(third.facts)
    assert isinstance(third.outcome, perennial.NotCompleted) and isinstance(third.outcome.reason, perennial.NodeSkipped)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_skipped_node_made_no_task_run(db_url: str) -> None:
    from tests.flow_support import task_run_count

    runtime, run = await _run(db_url, _linear_fail_mid, Num(n=2))
    async with runtime:
        assert await end_of(runtime, run) is not None
        count = await task_run_count(db_url)
    assert count == 2


@pytest.mark.integration
@pytest.mark.asyncio
async def test_one_failed_branch_of_a_fan_out_fails_the_graph_and_the_other_branches_still_complete(db_url: str) -> None:
    runtime, run = await _run(db_url, _fan_out_one_fails, Num(n=3), then_after=timedelta(minutes=6))
    async with runtime:
        end = await end_of(runtime, run)
        state = await run_state_of(runtime, run)
        root = await node_of(runtime, run, 'root', ok_task)
        bad = await node_of(runtime, run, 'bad', fail_task)
        good_1 = await node_of(runtime, run, 'good_1', ok_task)
        good_2 = await node_of(runtime, run, 'good_2', ok_task)
    assert isinstance(end, perennial.NotCompleted) and isinstance(end.reason, perennial.EndJoinNotMet), end
    assert state == perennial.RunEnded(perennial.RunEndKind.FAILED)
    assert is_completed_step(root.facts)
    assert is_failed_step(bad.facts)
    assert good_1.outcome == perennial.Completed(3) and good_2.outcome == perennial.Completed(3)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_join_of_all_does_not_start_when_one_parent_failed_while_the_other_parents_completed_and_the_graph_fails(
    db_url: str,
) -> None:
    runtime, run = await _run(db_url, _fan_in_one_fails, Num(n=2), then_after=timedelta(minutes=6))
    async with runtime:
        end = await end_of(runtime, run)
        state = await run_state_of(runtime, run)
        bad = await node_of(runtime, run, 'bad', fail_task)
        good_1 = await node_of(runtime, run, 'good_1', ok_task)
        good_2 = await node_of(runtime, run, 'good_2', ok_task)
        join = await node_of(runtime, run, 'join', sum_task)
    assert isinstance(end, perennial.NotCompleted) and isinstance(end.reason, perennial.EndJoinNotMet), end
    assert state == perennial.RunEnded(perennial.RunEndKind.FAILED)
    assert is_failed_step(bad.facts)
    assert is_completed_step(good_1.facts) and is_completed_step(good_2.facts)
    assert is_skipped_step(join.facts)


# --- the end rule -------------------------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_graph_completes_when_the_required_task_succeeds_and_an_optional_task_failed(db_url: str) -> None:
    runtime, run = await _run(db_url, _required_and_optional, Num(n=6))
    async with runtime:
        end = await end_of(runtime, run)
        state = await run_state_of(runtime, run)
        required = await node_of(runtime, run, 'required', ok_task)
        optional = await node_of(runtime, run, 'optional', fail_task)
    assert end == perennial.Completed(6)
    assert state == perennial.RunEnded(perennial.RunEndKind.COMPLETED)
    assert is_completed_step(required.facts) and required.outcome == perennial.Completed(6)
    assert is_failed_step(optional.facts) and optional.outcome == FlowError(why='failed:6')


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_graph_fails_when_a_required_task_fails_and_another_task_has_completed(db_url: str) -> None:
    runtime, run = await _run(db_url, _required_fails, Num(n=6), then_after=timedelta(minutes=6))
    async with runtime:
        end = await end_of(runtime, run)
        state = await run_state_of(runtime, run)
        required = await node_of(runtime, run, 'required', fail_task)
        other = await node_of(runtime, run, 'other', ok_task)
    assert isinstance(end, perennial.NotCompleted) and isinstance(end.reason, perennial.EndJoinNotMet), end
    assert state == perennial.RunEnded(perennial.RunEndKind.FAILED)
    assert is_failed_step(required.facts)
    assert is_completed_step(other.facts) and other.outcome == perennial.Completed(6)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_graph_completes_when_one_case_of_an_any_rule_is_met_although_the_other_case_failed(db_url: str) -> None:
    runtime, run = await _run(db_url, _two_cases, Num(n=8))
    async with runtime:
        end = await end_of(runtime, run)
        state = await run_state_of(runtime, run)
        case_one = await node_of(runtime, run, 'case_one', fail_task)
        case_two = await node_of(runtime, run, 'case_two', ok_task)
        winner = await node_of(runtime, run, 'winner', ok_task)
    assert end == perennial.Completed(8)
    assert is_completed_step(winner.facts)
    assert state == perennial.RunEnded(perennial.RunEndKind.COMPLETED)
    assert is_failed_step(case_one.facts)
    assert is_completed_step(case_two.facts)


# --- joins --------------------------------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_any_join_is_skipped_when_every_parent_failed_and_the_graph_fails(db_url: str) -> None:
    runtime, run = await _run(db_url, _any_all_fail, Num(n=1))
    async with runtime:
        end = await end_of(runtime, run)
        state = await run_state_of(runtime, run)
        gate = await node_of(runtime, run, 'gate', ok_task)
    assert isinstance(end, perennial.NotCompleted) and isinstance(end.reason, perennial.EndJoinNotMet), end
    assert state == perennial.RunEnded(perennial.RunEndKind.FAILED)
    assert is_skipped_step(gate.facts)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_quorum_that_cannot_be_met_skips_its_task_while_the_third_parent_has_completed_and_the_graph_fails(
    db_url: str,
) -> None:
    runtime, run = await _run(db_url, _quorum_impossible, Num(n=1), then_after=timedelta(minutes=6))
    async with runtime:
        end = await end_of(runtime, run)
        state = await run_state_of(runtime, run)
        one = await node_of(runtime, run, 'one', fail_task)
        two = await node_of(runtime, run, 'two', fail_task)
        three = await node_of(runtime, run, 'three', ok_task)
        gate = await node_of(runtime, run, 'gate', ok_task)
    assert isinstance(end, perennial.NotCompleted) and isinstance(end.reason, perennial.EndJoinNotMet), end
    assert state == perennial.RunEnded(perennial.RunEndKind.FAILED)
    assert is_failed_step(one.facts) and is_failed_step(two.facts)
    assert is_completed_step(three.facts)
    assert is_skipped_step(gate.facts)




# --- reading the value of a parent ---------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_that_reads_the_value_of_a_parent_that_its_any_join_does_not_require_is_refused_at_the_definition(
    db_url: str,
) -> None:
    definitions = perennial.Definitions(tasks=FLOW_TASKS, workflows=(_value_of_a_parent_the_join_does_not_require,))
    created = await perennial.TestRuntime.create(definitions, url=db_url)
    assert isinstance(created, perennial.Err), created
    assert isinstance(created.error, perennial.InvalidConfig), created
    codes = {problem.code for problem in created.error.problems}
    assert codes == {perennial.CheckProblemCode.NODE_VALUE_NOT_REQUIRED_BY_WAITS_FOR}, created.error.problems


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_that_reads_the_value_of_a_parent_waits_for_that_parent_and_reads_its_value(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        run = await start_graph(runtime, _value_of_a_slow_parent_that_the_join_requires, Num(n=1))
        await run_idle(runtime)
        fast = await node_of(runtime, run, 'fast', ok_task)
        reader_before = await node_of(runtime, run, 'reader', ok_task)
        assert is_completed_step(fast.facts)
        assert is_open_step(reader_before.facts), reader_before.facts
        assert isinstance(reader_before.facts, (perennial.StepEnded, perennial.StepOpen)), reader_before.facts
        assert isinstance(reader_before.facts.run, perennial.StepRunNotMadeYet)
        assert isinstance(await runtime.clock.advance(timedelta(minutes=11)), perennial.Ok)
        await run_idle(runtime)
        end = await end_of(runtime, run)
    assert end == perennial.Completed(7)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_any_join_task_that_reads_the_outcome_of_a_member_that_has_not_ended_gets_an_outcome_it_can_read(
    db_url: str,
) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        run = await start_graph(runtime, _any_reads_outcome_of_an_unended_member, Num(n=1))
        await run_idle(runtime)
        reader = await node_of(runtime, run, 'reader', error_text_task)
    assert is_completed_step(reader.facts), reader.outcome


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_that_reads_the_value_of_a_parent_that_its_quorum_does_not_require_is_refused_at_the_definition(
    db_url: str,
) -> None:
    definitions = perennial.Definitions(tasks=FLOW_TASKS, workflows=(_value_of_a_parent_the_quorum_does_not_require,))
    created = await perennial.TestRuntime.create(definitions, url=db_url)
    assert isinstance(created, perennial.Err), created
    assert isinstance(created.error, perennial.InvalidConfig), created
    codes = {problem.code for problem in created.error.problems}
    assert codes == {perennial.CheckProblemCode.NODE_VALUE_NOT_REQUIRED_BY_WAITS_FOR}, created.error.problems
