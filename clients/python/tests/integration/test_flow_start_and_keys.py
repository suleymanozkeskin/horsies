# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""The start of a graph: keys, refused starts, retries and deadlines of nodes, times of node tasks, definition refusals."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone

import psycopg
import pytest

import horsies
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

MINUTE = timedelta(minutes=1)
# Nothing listens on port 1: each try is refused at once, so the first refusal comes long before this bound. The bound
# only ends the retries.
CLOSED_PORT_GIVE_UP = timedelta(milliseconds=100)


def _graph(name: str) -> horsies.GraphDecorator[Num]:
    return horsies.graph(
        name,
        version=1,
        execution=horsies.Execution.SHARED,
        deadline=timedelta(minutes=60),
        retention=horsies.Retention.days(7),
        check_inputs=(Num(n=1),),
    )


@horsies.task(
    'st_flaky',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=horsies.Retention.days(7),
    retry=horsies.Retry.fixed(max_attempts=3, delay=timedelta(seconds=2), on=(FlowError,)),
)
async def _flaky(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int, FlowError]:
    return horsies.Err(FlowError(why=f'attempt {attempt.number} of {value.n}'))


@_graph('st_two_nodes')
def _two_nodes(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[int]:
    first = g.task('first', ok_task, data)
    second = g.task('second', ok_task, Num(first.value()), waits_for=horsies.AllOf(first))
    return g.end(output=second, completes_when=horsies.AllOf(second))


@_graph('st_other_graph')
def _other_graph(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[int]:
    only = g.task('only', ok_task, data)
    return g.end(output=only, completes_when=horsies.AllOf(only))


@_graph('st_retried_root_and_dependent')
def _retried_root_and_dependent(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[int]:
    root = g.task('root', _flaky, data)
    later = g.task('later', _flaky, data, waits_for=horsies.AllOf(root.ended()))
    return g.end(output=later, completes_when=horsies.AllOf(later))


@_graph('st_deadline_on_a_node')
def _deadline_on_a_node(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[int]:
    only = g.task('only', ok_task, data, deadline=horsies.Deadline.first_attempt(timedelta(seconds=90)))
    return g.end(output=only, completes_when=horsies.AllOf(only))


@_graph('st_child_parent')
def _child_parent(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[int]:
    child = g.child('child', _two_nodes, data)
    return g.end(output=child, completes_when=horsies.AllOf(child))


@horsies.task(
    'st_same_name',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=horsies.Retention.days(7),
)
async def _task_named_like_a_graph(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[str]:
    _ = attempt
    return horsies.Ok(f'task {value.n}')


@horsies.graph(
    'st_same_name',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(minutes=60),
    retention=horsies.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _graph_named_like_a_task(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[int]:
    only = g.task('only', ok_task, data)
    return g.end(output=only, completes_when=horsies.AllOf(only))


@_graph('st_cycle_a')
def _cycle_a(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[int]:
    child = g.child('b', _cycle_b, data)
    return g.end(output=child, completes_when=horsies.AllOf(child))


@_graph('st_cycle_b')
def _cycle_b(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[int]:
    child = g.child('a', _cycle_a, data)
    return g.end(output=child, completes_when=horsies.AllOf(child))


DEFINITIONS = horsies.Definitions(
    tasks=(*FLOW_TASKS, _flaky, _task_named_like_a_graph),
    workflows=(
        _two_nodes, _other_graph, _retried_root_and_dependent, _deadline_on_a_node, _child_parent,
        _graph_named_like_a_task,
    ),
)


async def _open(db_url: str) -> horsies.TestRuntime:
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
        assert isinstance(started, horsies.Started), started
        state_before_run = await runtime.app.state(started.run)
        await run_idle(runtime)
        steps = await runtime.app.steps(started.run, page_size=10)
        end = await end_of(runtime, started.run)
    assert isinstance(state_before_run, horsies.Found), state_before_run
    open_state = state_before_run.value.state
    assert isinstance(open_state, horsies.WorkflowRunOpen) and open_state.code is horsies.WorkflowRunStateCode.ACTIVE
    assert state_before_run.value.workflow_name == 'st_two_nodes' and state_before_run.value.form.name == 'GRAPH'
    assert before - timedelta(seconds=1) <= state_before_run.value.started_at <= after + timedelta(seconds=1)
    assert isinstance(steps, horsies.Found), steps
    assert [step.node for step in steps.value.items] == ['first', 'second'] and end == horsies.Completed(5)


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
            assert isinstance(step.facts, horsies.StepEnded) and isinstance(step.facts.run, horsies.StepHasRun)
            assert isinstance(step.facts.run.run, horsies.TaskRunId)
            found = await runtime.app.state(horsies.TaskRunRef.of_id(step.facts.run.run))
            assert isinstance(found, horsies.Found), found
            task_states.append(found.value)
    assert task_states[0].sent_at >= before - timedelta(seconds=1)
    assert task_states[1].sent_at >= first.facts.recorded_at - timedelta(seconds=1), 'made after the first node ended'
    assert all(isinstance(s.origin, horsies.SentByRun) for s in task_states)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_child_graph_and_its_node_tasks_are_made_after_the_start_of_the_parent(db_url: str) -> None:
    runtime = await _open(db_url)
    async with runtime:
        before = datetime.now(timezone.utc)
        run = await start_graph(runtime, _child_parent, Num(n=3))
        await run_idle(runtime)
        child_step = await runtime.app.step(run, 'child', _two_nodes)
        assert isinstance(child_step, horsies.Found), child_step
        end = await end_of(runtime, run)
        rows = await table_count(db_url, 'horsies_workflow_runs')
    assert end == horsies.Completed(3) and rows == 2
    assert child_step.value.facts.recorded_at >= before - timedelta(seconds=1)


# --- keyed starts


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_second_keyed_start_with_the_same_input_gives_the_same_run_and_another_input_is_a_key_conflict(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        key = horsies.Once('st-key', keep=timedelta(days=1))
        first = await runtime.app.start_keyed(_two_nodes, Num(n=1), key=key)
        assert isinstance(first, horsies.Started) and not first.already_started, first
        await run_idle(runtime)
        rows_before = await table_count(db_url, 'horsies_workflow_runs')
        task_runs_before = await table_count(db_url, 'horsies_task_runs')
        same = await runtime.app.start_keyed(_two_nodes, Num(n=1), key=key)
        other_input = await runtime.app.start_keyed(_two_nodes, Num(n=2), key=key)
        other_graph = await runtime.app.start_keyed(_other_graph, Num(n=1), key=key)
        await run_idle(runtime)
        rows_after = await table_count(db_url, 'horsies_workflow_runs')
        task_runs_after = await table_count(db_url, 'horsies_task_runs')
    assert isinstance(same, horsies.Started) and same.already_started and same.run.id == first.run.id, same
    assert isinstance(other_input, horsies.KeyConflict) and other_input.run.id == first.run.id, other_input
    assert isinstance(other_graph, horsies.Started) and not other_graph.already_started, 'a key belongs to one graph'
    assert other_graph.run.id != first.run.id
    assert (rows_after - rows_before, task_runs_after - task_runs_before) == (1, 1), 'only the other graph started a run'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_concurrent_starts_under_one_key_give_one_run_and_with_two_inputs_one_wins_and_the_other_conflicts(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        key = horsies.Once('st-race', keep=timedelta(days=1))
        same = await asyncio.gather(*(runtime.app.start_keyed(_two_nodes, Num(n=1), key=key) for _ in range(5)))
        race_key = horsies.Once('st-race-two', keep=timedelta(days=1))
        mixed = await asyncio.gather(
            runtime.app.start_keyed(_two_nodes, Num(n=1), key=race_key),
            runtime.app.start_keyed(_two_nodes, Num(n=2), key=race_key),
        )
        rows = await table_count(db_url, 'horsies_workflow_runs')
    assert all(isinstance(s, horsies.Started) for s in same), same
    same_starts = [s for s in same if isinstance(s, horsies.Started)]
    assert len({s.run.id for s in same_starts}) == 1 and sum(1 for s in same_starts if not s.already_started) == 1, same
    kinds = sorted(type(m).__name__ for m in mixed)
    assert kinds == ['KeyConflict', 'Started'], mixed
    assert rows == 2


@pytest.mark.integration
@pytest.mark.asyncio
async def test_concurrent_unkeyed_starts_of_one_graph_make_distinct_runs(db_url: str) -> None:
    runtime = await _open(db_url)
    async with runtime:
        started = await asyncio.gather(*(runtime.app.start(_two_nodes, Num(n=1)) for _ in range(4)))
        rows = await table_count(db_url, 'horsies_workflow_runs')
    assert all(isinstance(s, horsies.Started) for s in started), started
    started_runs = [s for s in started if isinstance(s, horsies.Started)]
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
        rows = await table_count(db_url, 'horsies_workflow_runs')
        task_runs = await table_count(db_url, 'horsies_task_runs')
    assert isinstance(negative, horsies.NotStarted) and isinstance(negative.reason, horsies.InvalidCall), negative
    assert negative.reason.code is horsies.InvalidCallCode.DURATION_OUT_OF_RANGE, negative
    assert isinstance(unencodable, horsies.NotStarted) and isinstance(unencodable.reason, horsies.InvalidCall)
    assert unencodable.reason.code is horsies.InvalidCallCode.INPUT_REFUSED, unencodable
    assert (rows, task_runs) == (0, 0)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_start_through_a_handle_that_cannot_reach_the_database_is_not_started_with_a_transient_unreachable_reason(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        created = horsies.AsyncHorsies.create(
            DEFINITIONS,
            database=horsies.Database(url='postgresql://postgres@127.0.0.1:1/x'),
            give_up_after=CLOSED_PORT_GIVE_UP,
        )
        assert isinstance(created, horsies.Ok), created
        async with created.value as app:
            outcome = await app.start(_two_nodes, Num(n=1))
        rows = await table_count(db_url, 'horsies_workflow_runs')
    assert isinstance(outcome, horsies.NotStarted) and isinstance(outcome.reason, horsies.TransientError), outcome
    assert outcome.reason.code is horsies.TransientCode.DATABASE_UNREACHABLE, outcome
    assert outcome.reason.retry is horsies.RetryCondition.LATER, outcome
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
            assert isinstance(await runtime.clock.advance(timedelta(seconds=3)), horsies.Ok)
        await run_idle(runtime)
        attempts = []
        for name in ('root', 'later'):
            step = await node_of(runtime, run, name, _flaky)
            assert isinstance(step.facts, horsies.StepEnded) and isinstance(step.facts.run, horsies.StepHasRun), step
            assert isinstance(step.facts.run.run, horsies.TaskRunId)
            found = await runtime.app.attempts(horsies.TaskRunRef.of_id(step.facts.run.run))
            assert isinstance(found, horsies.Found), found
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
        assert isinstance(step.facts, horsies.StepEnded) and isinstance(step.facts.run, horsies.StepHasRun), step
        assert isinstance(step.facts.run.run, horsies.TaskRunId)
        found = await runtime.app.state(horsies.TaskRunRef.of_id(step.facts.run.run))
        assert isinstance(found, horsies.Found), found
    state = found.value
    assert state.deadline is not None
    assert timedelta(seconds=85) <= state.deadline - state.due_at <= timedelta(seconds=95), state


# --- definitions


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_graph_and_a_task_with_the_same_name_run_side_by_side(db_url: str) -> None:
    runtime = await _open(db_url)
    async with runtime:
        graph_run = await start_graph(runtime, _graph_named_like_a_task, Num(n=6))
        sent = await runtime.app.send(_task_named_like_a_graph, Num(n=7))
        assert isinstance(sent, horsies.Sent), sent
        await run_idle(runtime)
        graph_end = await end_of(runtime, graph_run)
        task_end = await runtime.app.wait(sent.run, max_wait=timedelta(seconds=5))
        state = await run_state_of(runtime, graph_run)
    assert graph_end == horsies.Completed(6) and task_end == horsies.Completed('task 7')
    assert state == horsies.RunEnded(horsies.RunEndKind.COMPLETED)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_two_graphs_that_name_each_other_as_children_are_refused_at_create_as_unbounded_nesting(
    db_url: str,
) -> None:
    created = await horsies.TestRuntime.create(
        horsies.Definitions(tasks=FLOW_TASKS, workflows=(_cycle_a, _cycle_b)), url=db_url
    )
    assert isinstance(created, horsies.Err) and isinstance(created.error, horsies.InvalidConfig), created
    problems = created.error.problems
    assert {(problem.code, problem.subject.text) for problem in problems} == {
        (horsies.CheckProblemCode.CHILD_NESTING_CANNOT_END, 'workflow st_cycle_a version 1 check input 0'),
        (horsies.CheckProblemCode.CHILD_NESTING_CANNOT_END, 'workflow st_cycle_b version 1 check input 0'),
    }, problems
    assert all('unbounded child graph nesting' in problem.detail for problem in problems), problems
    assert all(problem.severity == 'PROBLEM' for problem in problems)


_ = psycopg
