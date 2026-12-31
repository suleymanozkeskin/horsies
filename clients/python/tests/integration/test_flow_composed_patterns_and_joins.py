# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""Graphs of several joins at once (diamond, quorum, recovery branch) and the times of skipped nodes, on the test runtime.

Timing comes from `g.sleep` nodes and the test clock: an arm that sleeps ends when the clock passes its sleep.
"""

from __future__ import annotations

from datetime import timedelta

import pytest

import perennial
from tests.flow_support import (
    FLOW_TASKS,
    Num,
    Seen,
    end_of,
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

MINUTE = timedelta(minutes=1)


def _graph(name: str) -> perennial.GraphDecorator[Num]:
    return perennial.graph(
        name,
        version=1,
        execution=perennial.Execution.SHARED,
        deadline=perennial.RunDeadline.after(timedelta(minutes=60)),
        retention=perennial.Retention.days(7),
        check_inputs=(Num(n=1),),
    )


@_graph('cp_diamond_any')
def _diamond_any(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    root = g.task('root', ok_task, data)
    quick = g.task('quick', ok_task, Num(root.value()), waits_for=perennial.AllOf(root))
    pause = g.sleep('pause', 5 * MINUTE, waits_for=perennial.AllOf(root))
    late = g.task('late', ok_task, data, waits_for=perennial.AllOf(pause))
    sink = g.task('sink', ok_task, data, waits_for=perennial.AnyOf(quick, late))
    after = g.task('after', ok_task, Num(sink.value()), waits_for=perennial.AllOf(sink))
    return g.end(output=after, completes_when=perennial.AllOf(after, late))


@_graph('cp_diamond_any_first_arm_fails')
def _diamond_any_first_arm_fails(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    bad = g.task('bad', fail_task, data)
    pause = g.sleep('pause', 5 * MINUTE)
    good = g.task('good', ok_task, data, waits_for=perennial.AllOf(pause))
    sink = g.task('sink', ok_task, data, waits_for=perennial.AnyOf(bad, good))
    return g.end(output=sink, completes_when=perennial.AllOf(sink, bad.ended()))


@_graph('cp_sink_reads_the_failed_arm')
def _sink_reads_the_failed_arm(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    bad = g.task('bad', fail_task, data)
    pause = g.sleep('pause', 5 * MINUTE)
    good = g.task('good', ok_task, data, waits_for=perennial.AllOf(pause))
    sink = g.task(
        'sink',
        _count_completed,
        Seen(outcomes=perennial.outcomes_of([bad, good])),
        waits_for=perennial.AllOf(bad.ended(), good.ended()),
    )
    return g.end(output=sink, completes_when=perennial.AllOf(sink))


@perennial.task(
    'cp_count_completed',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=perennial.Retention.days(7),
)
async def _count_completed(attempt: perennial.AsyncAttempt, value: Seen) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(sum(1 for item in value.outcomes if isinstance(item, perennial.Completed)))


@_graph('cp_quorum_of_four')
def _quorum_of_four(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    arms = []
    for index, minutes in enumerate((1, 2, 10, 10)):
        pause = g.sleep(f'pause_{index}', minutes * MINUTE)
        arms.append(g.task(f'arm_{index}', ok_task, data, waits_for=perennial.AllOf(pause)))
    gate = g.task('gate', ok_task, data, waits_for=perennial.QuorumOf(2, *arms))
    return g.end(output=gate, completes_when=perennial.AllOf(gate))


@_graph('cp_quorum_with_a_failure')
def _quorum_with_a_failure(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    one = g.task('one', ok_task, data)
    pause_two = g.sleep('pause_two', 2 * MINUTE)
    two = g.task('two', fail_task, data, waits_for=perennial.AllOf(pause_two))
    pause_three = g.sleep('pause_three', 4 * MINUTE)
    three = g.task('three', ok_task, data, waits_for=perennial.AllOf(pause_three))
    gate = g.task('gate', ok_task, data, waits_for=perennial.QuorumOf(2, one, two, three))
    return g.end(output=gate, completes_when=perennial.AllOf(gate))


@_graph('cp_recovery_branch')
def _recovery_branch(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    bad = g.task('bad', fail_task, data)
    recover = g.task('recover', ok_task, data, waits_for=perennial.AllOf(bad.ended()))
    pause = g.sleep('pause', 5 * MINUTE)
    other = g.task('other', ok_task, data, waits_for=perennial.AllOf(pause))
    join = g.task('join', ok_task, Num(other.value()), waits_for=perennial.AllOf(recover, other))
    return g.end(output=join, completes_when=perennial.AllOf(join, bad.ended()))


@_graph('cp_recovery_fails')
def _recovery_fails(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    bad = g.task('bad', fail_task, data)
    recover = g.task('recover', fail_task, data, waits_for=perennial.AllOf(bad.ended()))
    next_one = g.task('next_one', ok_task, data, waits_for=perennial.AllOf(recover))
    next_two = g.task('next_two', ok_task, data, waits_for=perennial.AllOf(recover))
    return g.end(output=next_one, completes_when=perennial.AllOf(next_one, next_two))


@_graph('cp_recovery_on_a_diamond')
def _recovery_on_a_diamond(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    root = g.task('root', ok_task, data)
    arm_b = g.task('arm_b', fail_task, data, waits_for=perennial.AllOf(root))
    arm_c = g.task('arm_c', fail_task, data, waits_for=perennial.AllOf(root))
    recover = g.task('recover', ok_task, data, waits_for=perennial.AllOf(arm_b.ended()))
    return g.end(output=recover, completes_when=perennial.AllOf(recover, arm_c.ended()))


@_graph('cp_skip_of_an_any_join')
def _skip_of_an_any_join(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    one = g.task('one', fail_task, data)
    two = g.task('two', fail_task, data)
    gate = g.task('gate', ok_task, data, waits_for=perennial.AnyOf(one, two))
    return g.end(output=gate, completes_when=perennial.AllOf(gate))


@_graph('cp_skip_after_a_failed_parent')
def _skip_after_a_failed_parent(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    bad = g.task('bad', fail_task, data)
    after = g.task('after', ok_task, data, waits_for=perennial.AllOf(bad))
    return g.end(output=after, completes_when=perennial.AllOf(after))


DEFINITIONS = perennial.Definitions(
    tasks=(*FLOW_TASKS, _count_completed),
    workflows=(
        _diamond_any, _diamond_any_first_arm_fails, _sink_reads_the_failed_arm, _quorum_of_four, _quorum_with_a_failure,
        _recovery_branch, _recovery_fails, _recovery_on_a_diamond, _skip_of_an_any_join, _skip_after_a_failed_parent,
    ),
)


async def _start[T](
    db_url: str, graph: perennial.Graph[Num, T], value: Num | None = None
) -> tuple[perennial.TestRuntime, perennial.GraphRunRef[Num, T]]:
    runtime = await open_runtime(DEFINITIONS, db_url)
    run = await start_graph(runtime, graph, value or Num(n=2))
    await run_idle(runtime)
    return runtime, run


async def _advance(runtime: perennial.TestRuntime, by: timedelta) -> None:
    assert isinstance(await runtime.clock.advance(by), perennial.Ok)
    await run_idle(runtime)


async def _open_run(runtime: perennial.TestRuntime, run: perennial.AnyWorkflowRunRef) -> bool:
    return isinstance(await run_state_of(runtime, run), (perennial.WorkflowRunOpen, perennial.WorkflowRunPaused))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_any_join_sink_starts_with_the_first_arm_while_the_late_arm_is_open_and_the_graph_completes_after_both(
    db_url: str,
) -> None:
    runtime, run = await _start(db_url, _diamond_any)
    async with runtime:
        quick = await node_of(runtime, run, 'quick', ok_task)
        late_before = await node_of(runtime, run, 'late', ok_task)
        sink = await node_of(runtime, run, 'sink', ok_task)
        after_before = await node_of(runtime, run, 'after', ok_task)
        open_before = await _open_run(runtime, run)
        await _advance(runtime, 6 * MINUTE)
        late_after = await node_of(runtime, run, 'late', ok_task)
        end = await end_of(runtime, run)
    assert is_completed_step(quick.facts) and is_completed_step(sink.facts) and is_completed_step(after_before.facts)
    assert is_open_step(late_before.facts) and open_before, 'the graph waits for the late arm'
    assert is_completed_step(late_after.facts) and end == perennial.Completed(2)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_any_join_sink_stays_open_while_the_only_ended_arm_failed_and_starts_when_the_other_arm_succeeds(
    db_url: str,
) -> None:
    runtime, run = await _start(db_url, _diamond_any_first_arm_fails)
    async with runtime:
        bad = await node_of(runtime, run, 'bad', fail_task)
        sink_before = await node_of(runtime, run, 'sink', ok_task)
        open_before = await _open_run(runtime, run)
        await _advance(runtime, 6 * MINUTE)
        sink_after = await node_of(runtime, run, 'sink', ok_task)
        end = await end_of(runtime, run)
    assert is_failed_step(bad.facts) and is_open_step(sink_before.facts) and open_before
    assert is_completed_step(sink_after.facts)
    assert end == perennial.Completed(2), 'the end rule counts the failed arm as ended, so the graph completes'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_sink_that_waits_for_the_end_of_both_arms_starts_when_both_ended_and_reads_the_failed_and_the_completed_outcome(
    db_url: str,
) -> None:
    runtime, run = await _start(db_url, _sink_reads_the_failed_arm)
    async with runtime:
        sink_before = await node_of(runtime, run, 'sink', _count_completed)
        await _advance(runtime, 6 * MINUTE)
        end = await end_of(runtime, run)
    assert is_open_step(sink_before.facts)
    assert end == perennial.Completed(1), 'one of the two outcomes is a completed value'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_quorum_of_two_out_of_four_stays_open_after_one_success_starts_after_the_second_and_the_graph_ends_after_the_other_arms(
    db_url: str,
) -> None:
    runtime, run = await _start(db_url, _quorum_of_four)
    async with runtime:
        assert isinstance(await runtime.clock.advance(90 * timedelta(seconds=1)), perennial.Ok)
        await run_idle(runtime)
        after_one = await node_of(runtime, run, 'gate', ok_task)
        await _advance(runtime, 1 * MINUTE)
        after_two = await node_of(runtime, run, 'gate', ok_task)
        late_arm = await node_of(runtime, run, 'arm_3', ok_task)
        end_while_arms_run = await end_of(runtime, run)
        await _advance(runtime, 10 * MINUTE)
        end = await end_of(runtime, run)
    assert is_open_step(after_one.facts), 'one success of four is not a quorum of two'
    assert is_completed_step(after_two.facts) and not is_completed_step(late_arm.facts)
    assert isinstance(end_while_arms_run, perennial.StillOpen), 'the graph ends when every node has ended, not at the gate'
    assert end == perennial.Completed(2)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_quorum_of_two_out_of_three_stays_open_after_a_failure_and_after_a_success_and_starts_at_the_second_success(
    db_url: str,
) -> None:
    runtime, run = await _start(db_url, _quorum_with_a_failure)
    async with runtime:
        after_one_success = await node_of(runtime, run, 'gate', ok_task)
        await _advance(runtime, 3 * MINUTE)
        two = await node_of(runtime, run, 'two', fail_task)
        after_success_and_failure = await node_of(runtime, run, 'gate', ok_task)
        await _advance(runtime, 2 * MINUTE)
        after_second_success = await node_of(runtime, run, 'gate', ok_task)
        end = await end_of(runtime, run)
    assert is_open_step(after_one_success.facts)
    assert is_failed_step(two.facts) and is_open_step(after_success_and_failure.facts), 'two of three can still hold'
    assert is_completed_step(after_second_success.facts) and end == perennial.Completed(2)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_failed_arm_starts_its_recovery_node_and_the_join_after_the_recovery_and_the_other_arm_waits_for_both(
    db_url: str,
) -> None:
    runtime, run = await _start(db_url, _recovery_branch)
    async with runtime:
        recover = await node_of(runtime, run, 'recover', ok_task)
        join_before = await node_of(runtime, run, 'join', ok_task)
        await _advance(runtime, 6 * MINUTE)
        join_after = await node_of(runtime, run, 'join', ok_task)
        end = await end_of(runtime, run)
    assert is_completed_step(recover.facts) and is_open_step(join_before.facts)
    assert is_completed_step(join_after.facts) and end == perennial.Completed(2)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_recovery_node_that_fails_skips_the_two_nodes_after_it_and_the_graph_fails(db_url: str) -> None:
    runtime, run = await _start(db_url, _recovery_fails)
    async with runtime:
        recover = await node_of(runtime, run, 'recover', fail_task)
        skipped = [await node_of(runtime, run, name, ok_task) for name in ('next_one', 'next_two')]
        end = await end_of(runtime, run)
        state = await run_state_of(runtime, run)
    assert is_failed_step(recover.facts) and all(is_skipped_step(node.facts) for node in skipped)
    assert isinstance(end, perennial.NotCompleted) and isinstance(end.reason, perennial.EndJoinNotMet), end
    assert state == perennial.RunEnded(perennial.RunEndKind.FAILED)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_diamond_where_both_arms_fail_completes_when_the_end_rule_needs_only_the_recovery_of_one_arm(
    db_url: str,
) -> None:
    runtime, run = await _start(db_url, _recovery_on_a_diamond)
    async with runtime:
        arms = [await node_of(runtime, run, name, fail_task) for name in ('arm_b', 'arm_c')]
        recover = await node_of(runtime, run, 'recover', ok_task)
        end = await end_of(runtime, run)
    assert all(is_failed_step(arm.facts) for arm in arms) and is_completed_step(recover.facts)
    assert end == perennial.Completed(2)


# --- the time of a skipped node


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('graph', 'node', 'parent_names'),
    [(_skip_of_an_any_join, 'gate', ('one', 'two')), (_skip_after_a_failed_parent, 'after', ('bad',))],
    ids=['any_join_of_failed_parents', 'node_after_a_failed_parent'],
)
async def test_a_skipped_node_has_a_time_that_is_not_before_the_failure_that_skipped_it(
    db_url: str, graph: perennial.Graph[Num, int], node: str, parent_names: tuple[str, ...]
) -> None:
    runtime, run = await _start(db_url, graph)
    async with runtime:
        skipped = await node_of(runtime, run, node, ok_task)
        parents = [await node_of(runtime, run, name, fail_task) for name in parent_names]
    assert isinstance(skipped.facts, perennial.StepSkipped), skipped.facts
    assert skipped.facts.recorded_at is not None
    for parent in parents:
        if isinstance(parent.facts, perennial.StepEnded):
            assert skipped.facts.recorded_at >= parent.facts.recorded_at, (skipped.facts, parent.facts)


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    'point',
    [perennial.CrashPoint.AFTER_END_COMMIT, perennial.CrashPoint.AFTER_FRONTIER_COMMIT],
    ids=lambda point: point.name,
)
async def test_a_node_that_the_recovery_pass_skips_after_a_crash_has_a_time(db_url: str, point: perennial.CrashPoint) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        run = await start_graph(runtime, _skip_after_a_failed_parent, Num(n=1))
        runtime.crash_at(point)
        await run_idle(runtime)
        skipped = await node_of(runtime, run, 'after', ok_task)
        bad = await node_of(runtime, run, 'bad', fail_task)
        state = await run_state_of(runtime, run)
    assert isinstance(skipped.facts, perennial.StepSkipped) and is_failed_step(bad.facts), (skipped.facts, bad.facts)
    assert state == perennial.RunEnded(perennial.RunEndKind.FAILED)
    assert skipped.facts.recorded_at >= bad.facts.recorded_at


_ = sum_task
