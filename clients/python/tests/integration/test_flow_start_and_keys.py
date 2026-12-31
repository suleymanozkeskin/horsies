# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""The start of a graph: keys, refused starts, retries and deadlines of nodes, times of node tasks, definition refusals."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone

import psycopg
import pytest

import perennial
from tests.flow_support import (
    FLOW_TASKS,
    FlowError,
    Num,
    end_of,
    node_of,
    ok_task,
    open_runtime,
    run_idle,
    run_state_of,
    start_graph,
    table_count,
)
from tests.give_up_bounds import CLOSED_PORT_GIVE_UP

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


@perennial.task(
    'st_flaky',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=perennial.Retention.days(7),
    retry=perennial.Retry.fixed(max_attempts=3, delay=timedelta(seconds=2), on=(FlowError,)),
)
async def _flaky(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, FlowError]:
    return perennial.Err(FlowError(why=f'attempt {attempt.number} of {value.n}'))


@_graph('st_two_nodes')
def _two_nodes(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    first = g.task('first', ok_task, data)
    second = g.task('second', ok_task, Num(first.value()), waits_for=perennial.AllOf(first))
    return g.end(output=second, completes_when=perennial.AllOf(second))


@_graph('st_other_graph')
def _other_graph(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    only = g.task('only', ok_task, data)
    return g.end(output=only, completes_when=perennial.AllOf(only))


@_graph('st_retried_root_and_dependent')
def _retried_root_and_dependent(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    root = g.task('root', _flaky, data)
    later = g.task('later', _flaky, data, waits_for=perennial.AllOf(root.ended()))
    return g.end(output=later, completes_when=perennial.AllOf(later))


@_graph('st_deadline_on_a_node')
def _deadline_on_a_node(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    only = g.task('only', ok_task, data, start_by=perennial.FirstAttempt(timedelta(seconds=90)))
    return g.end(output=only, completes_when=perennial.AllOf(only))


@_graph('st_child_parent')
def _child_parent(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    child = g.child('child', _two_nodes, data)
    return g.end(output=child, completes_when=perennial.AllOf(child))


@perennial.task(
    'st_same_name',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=perennial.Retention.days(7),
)
async def _task_named_like_a_graph(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[str]:
    _ = attempt
    return perennial.Ok(f'task {value.n}')


@perennial.graph(
    'st_same_name',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=60)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _graph_named_like_a_task(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    only = g.task('only', ok_task, data)
    return g.end(output=only, completes_when=perennial.AllOf(only))


@_graph('st_cycle_a')
def _cycle_a(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    child = g.child('b', _cycle_b, data)
    return g.end(output=child, completes_when=perennial.AllOf(child))


@_graph('st_cycle_b')
def _cycle_b(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    child = g.child('a', _cycle_a, data)
    return g.end(output=child, completes_when=perennial.AllOf(child))


DEFINITIONS = perennial.Definitions(
    tasks=(*FLOW_TASKS, _flaky, _task_named_like_a_graph),
    workflows=(
        _two_nodes, _other_graph, _retried_root_and_dependent, _deadline_on_a_node, _child_parent,
        _graph_named_like_a_task,
    ),
)


async def _open(db_url: str) -> perennial.TestRuntime:
    return await open_runtime(DEFINITIONS, db_url)


# --- what a start writes


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_started_graph_is_open_active_with_a_start_time_inside_the_call_and_lists_its_nodes_in_order(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        before = datetime.now(timezone.utc)
        started = await runtime.app.start(_two_nodes, Num(n=5))
        after = datetime.now(timezone.utc)
        assert isinstance(started, perennial.Started), started
        state_before_run = await runtime.app.state(started.run)
        await run_idle(runtime)
        steps = await runtime.app.steps(started.run, page_size=10)
        end = await end_of(runtime, started.run)
    assert isinstance(state_before_run, perennial.Found), state_before_run
    open_state = state_before_run.value.state
    assert isinstance(open_state, perennial.WorkflowRunOpen) and open_state.code is perennial.WorkflowRunStateCode.ACTIVE
    assert state_before_run.value.workflow_name == 'st_two_nodes' and state_before_run.value.form.name == 'GRAPH'
    assert before - timedelta(seconds=1) <= state_before_run.value.started_at <= after + timedelta(seconds=1)
    assert isinstance(steps, perennial.Found), steps
    assert [step.node for step in steps.value.items] == ['first', 'second'] and end == perennial.Completed(5)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_task_run_of_each_node_is_made_when_the_node_starts_and_the_dependent_one_after_its_parent_ended(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        before = datetime.now(timezone.utc)
        run = await start_graph(runtime, _two_nodes, Num(n=1))
        await run_idle(runtime)
        first = await node_of(runtime, run, 'first', ok_task)
        second = await node_of(runtime, run, 'second', ok_task)
        task_states = []
        for step in (first, second):
            assert isinstance(step.facts, perennial.StepEnded) and isinstance(step.facts.run, perennial.StepHasRun)
            assert isinstance(step.facts.run.run_id, perennial.TaskRunId)
            found = await runtime.app.state(perennial.TaskRunRef.of_id(step.facts.run.run_id))
            assert isinstance(found, perennial.Found), found
            task_states.append(found.value)
    assert task_states[0].sent_at >= before - timedelta(seconds=1)
    assert task_states[1].sent_at >= first.facts.recorded_at - timedelta(seconds=1), 'made after the first node ended'
    assert all(isinstance(s.origin, perennial.SentByRun) for s in task_states)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_child_graph_and_its_node_tasks_are_made_after_the_start_of_the_parent(db_url: str) -> None:
    runtime = await _open(db_url)
    async with runtime:
        before = datetime.now(timezone.utc)
        run = await start_graph(runtime, _child_parent, Num(n=3))
        await run_idle(runtime)
        child_step = await runtime.app.step(run, 'child', _two_nodes)
        assert isinstance(child_step, perennial.Found), child_step
        end = await end_of(runtime, run)
        rows = await table_count(db_url, 'perennial_workflow_runs')
    assert end == perennial.Completed(3) and rows == 2
    assert child_step.value.facts.recorded_at >= before - timedelta(seconds=1)


# --- keyed starts


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_second_keyed_start_with_the_same_input_gives_the_same_run_and_another_input_is_a_key_conflict(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        key = perennial.Once('st-key', keep=timedelta(days=1))
        first = await runtime.app.start_keyed(_two_nodes, Num(n=1), key=key)
        assert isinstance(first, perennial.Started), first
        await run_idle(runtime)
        rows_before = await table_count(db_url, 'perennial_workflow_runs')
        task_runs_before = await table_count(db_url, 'perennial_task_runs')
        same = await runtime.app.start_keyed(_two_nodes, Num(n=1), key=key)
        other_input = await runtime.app.start_keyed(_two_nodes, Num(n=2), key=key)
        other_graph = await runtime.app.start_keyed(_other_graph, Num(n=1), key=key)
        await run_idle(runtime)
        rows_after = await table_count(db_url, 'perennial_workflow_runs')
        task_runs_after = await table_count(db_url, 'perennial_task_runs')
    assert isinstance(same, perennial.AlreadyStarted) and same.run.id == first.run.id, same
    assert isinstance(other_input, perennial.KeyConflict) and other_input.run.id == first.run.id, other_input
    assert isinstance(other_graph, perennial.Started), 'a key belongs to one graph'
    assert other_graph.run.id != first.run.id
    assert (rows_after - rows_before, task_runs_after - task_runs_before) == (1, 1), 'only the other graph started a run'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_concurrent_starts_under_one_key_give_one_run_and_with_two_inputs_one_wins_and_the_other_conflicts(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        key = perennial.Once('st-race', keep=timedelta(days=1))
        same = await asyncio.gather(*(runtime.app.start_keyed(_two_nodes, Num(n=1), key=key) for _ in range(5)))
        race_key = perennial.Once('st-race-two', keep=timedelta(days=1))
        mixed = await asyncio.gather(
            runtime.app.start_keyed(_two_nodes, Num(n=1), key=race_key),
            runtime.app.start_keyed(_two_nodes, Num(n=2), key=race_key),
        )
        rows = await table_count(db_url, 'perennial_workflow_runs')
    same_starts = [s for s in same if isinstance(s, (perennial.Started, perennial.AlreadyStarted))]
    assert len(same_starts) == len(same) and len({s.run.id for s in same_starts}) == 1, same
    assert sum(isinstance(s, perennial.Started) for s in same_starts) == 1, same
    kinds = sorted(type(m).__name__ for m in mixed)
    assert kinds == ['KeyConflict', 'Started'], mixed
    assert rows == 2


@pytest.mark.integration
@pytest.mark.asyncio
async def test_concurrent_unkeyed_starts_of_one_graph_make_distinct_runs(db_url: str) -> None:
    runtime = await _open(db_url)
    async with runtime:
        started = await asyncio.gather(*(runtime.app.start(_two_nodes, Num(n=1)) for _ in range(4)))
        rows = await table_count(db_url, 'perennial_workflow_runs')
    assert all(isinstance(s, perennial.Started) for s in started), started
    started_runs = [s for s in started if isinstance(s, perennial.Started)]
    assert len({s.run.id for s in started_runs}) == 4 and rows == 4


# --- refused and failed starts write nothing


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_start_that_is_refused_for_its_deadline_or_its_input_is_an_invalid_call_and_writes_no_run(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        negative = await runtime.app.start(_two_nodes, Num(n=1), deadline=timedelta(seconds=-5))
        unencodable = await runtime.app.start(_two_nodes, object())  # type: ignore[arg-type]  # SAFETY: the input holds a value that the wire refuses on purpose: the test sends it to see the refusal
        rows = await table_count(db_url, 'perennial_workflow_runs')
        task_runs = await table_count(db_url, 'perennial_task_runs')
    assert isinstance(negative, perennial.NotStarted) and isinstance(negative.reason, perennial.InvalidCall), negative
    assert negative.reason.code is perennial.InvalidCallCode.DURATION_OUT_OF_RANGE, negative
    assert isinstance(unencodable, perennial.NotStarted) and isinstance(unencodable.reason, perennial.InvalidCall)
    assert unencodable.reason.code is perennial.InvalidCallCode.INPUT_REFUSED, unencodable
    assert (rows, task_runs) == (0, 0)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_start_through_a_handle_that_cannot_reach_the_database_is_not_started_with_a_transient_unreachable_reason(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        created = perennial.AsyncPerennial.create(
            DEFINITIONS,
            database=perennial.Database(url='postgresql://postgres@127.0.0.1:1/x'),
            give_up_after=CLOSED_PORT_GIVE_UP,
        )
        assert isinstance(created, perennial.Ok), created
        async with created.value as app:
            outcome = await app.start(_two_nodes, Num(n=1))
        rows = await table_count(db_url, 'perennial_workflow_runs')
    assert isinstance(outcome, perennial.NotStarted) and isinstance(outcome.reason, perennial.TransientError), outcome
    assert outcome.reason.code is perennial.TransientCode.DATABASE_UNREACHABLE, outcome
    assert outcome.reason.retry is perennial.RetryCondition.LATER, outcome
    assert rows == 0


# --- the retry and the deadline of a node


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_node_tasks_of_a_graph_use_the_retry_policy_of_their_task_for_the_root_and_for_a_later_node(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        run = await start_graph(runtime, _retried_root_and_dependent, Num(n=4))
        for _ in range(4):
            await run_idle(runtime)
            assert isinstance(await runtime.clock.advance(timedelta(seconds=3)), perennial.Ok)
        await run_idle(runtime)
        attempts = []
        for name in ('root', 'later'):
            step = await node_of(runtime, run, name, _flaky)
            assert isinstance(step.facts, perennial.StepEnded) and isinstance(step.facts.run, perennial.StepHasRun), step
            assert isinstance(step.facts.run.run_id, perennial.TaskRunId)
            found = await runtime.app.attempts(perennial.TaskRunRef.of_id(step.facts.run.run_id))
            assert isinstance(found, perennial.Found), found
            attempts.append([a.number for a in found.value])
    assert attempts == [[1, 2, 3], [1, 2, 3]]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_deadline_that_a_node_names_is_the_deadline_of_its_task_run(db_url: str) -> None:
    runtime = await _open(db_url)
    async with runtime:
        run = await start_graph(runtime, _deadline_on_a_node, Num(n=1))
        await run_idle(runtime)
        step = await node_of(runtime, run, 'only', ok_task)
        assert isinstance(step.facts, perennial.StepEnded) and isinstance(step.facts.run, perennial.StepHasRun), step
        assert isinstance(step.facts.run.run_id, perennial.TaskRunId)
        found = await runtime.app.state(perennial.TaskRunRef.of_id(step.facts.run.run_id))
        assert isinstance(found, perennial.Found), found
    state = found.value
    assert state.start_by is not None
    assert timedelta(seconds=85) <= state.start_by - state.due_at <= timedelta(seconds=95), state


# --- definitions


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_graph_and_a_task_with_the_same_name_run_side_by_side(db_url: str) -> None:
    runtime = await _open(db_url)
    async with runtime:
        graph_run = await start_graph(runtime, _graph_named_like_a_task, Num(n=6))
        sent = await runtime.app.send(_task_named_like_a_graph, Num(n=7))
        assert isinstance(sent, perennial.Sent), sent
        await run_idle(runtime)
        graph_end = await end_of(runtime, graph_run)
        task_end = await runtime.app.wait(sent.run, max_wait=timedelta(seconds=5))
        state = await run_state_of(runtime, graph_run)
    assert graph_end == perennial.Completed(6) and task_end == perennial.Completed('task 7')
    assert state == perennial.RunEnded(perennial.RunEndKind.COMPLETED)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_two_graphs_that_name_each_other_as_children_are_refused_at_create_as_unbounded_nesting(
    db_url: str,
) -> None:
    created = await perennial.TestRuntime.create(
        perennial.Definitions(tasks=FLOW_TASKS, workflows=(_cycle_a, _cycle_b)), url=db_url
    )
    assert isinstance(created, perennial.Err) and isinstance(created.error, perennial.InvalidConfig), created
    problems = created.error.problems
    assert {(problem.code, problem.subject.text) for problem in problems} == {
        (perennial.CheckProblemCode.CHILD_NESTING_CANNOT_END, 'workflow st_cycle_a version 1 check input 0'),
        (perennial.CheckProblemCode.CHILD_NESTING_CANNOT_END, 'workflow st_cycle_b version 1 check input 0'),
    }, problems
    assert all('unbounded child graph nesting' in problem.detail for problem in problems), problems
    assert all(problem.severity == 'PROBLEM' for problem in problems)


_ = psycopg
