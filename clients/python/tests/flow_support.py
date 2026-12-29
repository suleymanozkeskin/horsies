# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""Shared tasks and read helpers of the workflow behaviour tests (graphs, child workflows, recovery, schedules)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Never, overload

import perennial

import perennial.sets


class FlowError(perennial.Error, code='FLOW_ERROR'):
    why: str


@dataclass(frozen=True)
class Num:
    n: int


@dataclass(frozen=True)
class Nums:
    values: tuple[int, ...]


@dataclass(frozen=True)
class Seen:
    outcomes: tuple[perennial.sets.NodeOutcome[int, FlowError], ...]


@dataclass(frozen=True)
class ErrorText:
    outcome: perennial.sets.NodeOutcome[int, FlowError] | perennial.sets.GraphChildNodeOutcome[int]


@perennial.task(
    'flow_ok',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def ok_task(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, FlowError]:
    _ = attempt
    return perennial.Ok(value.n)


@perennial.task(
    'flow_fail',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def fail_task(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, FlowError]:
    _ = attempt
    return perennial.Err(FlowError(why=f'failed:{value.n}'))


@perennial.task(
    'flow_sum',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def sum_task(attempt: perennial.AsyncAttempt, value: Nums) -> perennial.TaskResult[int, FlowError]:
    _ = attempt
    return perennial.Ok(sum(value.values))


@perennial.task(
    'flow_error_text',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def error_text_task(attempt: perennial.AsyncAttempt, value: ErrorText) -> perennial.TaskResult[str, FlowError]:
    """Gives the error text of a failed upstream outcome, `done:<n>` for a completed one, `other` for any other end."""
    _ = attempt
    match value.outcome:
        case perennial.Completed(n):
            return perennial.Ok(f'done:{n}')
        case FlowError(why=why):
            return perennial.Ok(f'error:{why}')
        case _:
            return perennial.Ok('other')


@perennial.task(
    'flow_count_completed',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def count_completed_task(attempt: perennial.AsyncAttempt, value: Seen) -> perennial.TaskResult[int, FlowError]:
    _ = attempt
    return perennial.Ok(sum(1 for item in value.outcomes if isinstance(item, perennial.Completed)))


FLOW_TASKS = (ok_task, fail_task, sum_task, error_text_task, count_completed_task)


async def open_runtime(definitions: perennial.Definitions, db_url: str) -> perennial.TestRuntime:
    created = await perennial.TestRuntime.create(definitions, url=db_url)
    assert isinstance(created, perennial.Ok), created
    return created.value


async def run_idle(runtime: perennial.TestRuntime) -> int:
    result = await runtime.run_until_idle(max_items=5_000)
    assert isinstance(result, perennial.Ok), result
    return result.value


async def start_graph[In, T](runtime: perennial.TestRuntime, graph: perennial.Graph[In, T], value: In) -> perennial.GraphRunRef[In, T]:
    started = await runtime.app.start(graph, value)
    assert isinstance(started, perennial.Started), started
    return started.run


async def end_of[In, T](runtime: perennial.TestRuntime, run: perennial.GraphRunRef[In, T]) -> perennial.sets.GraphWaitOutcome[T]:
    return await runtime.app.wait(run, max_wait=timedelta(seconds=5))


async def run_state_of(runtime: perennial.TestRuntime, run: perennial.AnyWorkflowRunRef) -> perennial.WorkflowRunState:
    found = await runtime.app.state(run)
    assert isinstance(found, perennial.Found), found
    return found.value.state


@overload
async def node_of[In, T, E](
    runtime: perennial.TestRuntime, run: perennial.GraphRunRef[object, object], node: str, definition: perennial.Task[In, T, E]
) -> perennial.StepState[T, E]: ...


@overload
async def node_of[In, T](
    runtime: perennial.TestRuntime, run: perennial.GraphRunRef[object, object], node: str, definition: perennial.Graph[In, T]
) -> perennial.StepState[T, Never, perennial.GraphStepReadEnd]: ...


async def node_of(
    runtime: perennial.TestRuntime,
    run: perennial.GraphRunRef[object, object],
    node: str,
    definition: perennial.Task[object, object, object] | perennial.Graph[object, object],
) -> perennial.StepState[object, object] | perennial.StepState[object, Never, perennial.GraphStepReadEnd]:
    """The facts and the outcome of one graph node."""
    found = await runtime.app.step(run, node, definition)
    assert isinstance(found, perennial.Found), found
    return found.value


def is_completed_step(facts: perennial.StepFacts) -> bool:
    return isinstance(facts, perennial.StepEnded) and facts.end is perennial.RunEndKind.COMPLETED


def is_failed_step(facts: perennial.StepFacts) -> bool:
    return isinstance(facts, perennial.StepEnded) and facts.end is perennial.RunEndKind.FAILED


def is_skipped_step(facts: perennial.StepFacts) -> bool:
    return isinstance(facts, perennial.StepSkipped)


def is_open_step(facts: perennial.StepFacts) -> bool:
    return isinstance(facts, perennial.StepOpen)


def task_run_id_of_step(facts: perennial.StepFacts) -> perennial.TaskRunId:
    """The id of the task run that a step made. The test fails (`AssertionError`) when the step has no task run."""
    assert isinstance(facts, (perennial.StepEnded, perennial.StepOpen)), facts
    assert isinstance(facts.run, perennial.StepHasRun), facts
    assert isinstance(facts.run.run_id, perennial.TaskRunId), facts
    return facts.run.run_id


async def attempt_times_of_step(runtime: perennial.TestRuntime, facts: perennial.StepFacts) -> tuple[datetime, datetime]:
    """`(began_at, ended_at)` of the one attempt of the task run that a step made."""
    assert isinstance(facts, (perennial.StepEnded, perennial.StepOpen)), facts
    assert isinstance(facts.run, perennial.StepHasRun), facts
    task_run = facts.run.run_id
    assert isinstance(task_run, perennial.TaskRunId), facts
    found = await runtime.app.attempts(perennial.TaskRunRef.of_id(task_run))
    assert isinstance(found, perennial.Found), found
    assert len(found.value) == 1, found.value
    attempt = found.value[0]
    assert isinstance(attempt, perennial.AttemptEnded), attempt
    assert attempt.began_at is not None, attempt
    return attempt.began_at, attempt.end.ended_at


async def task_run_count(db_url: str) -> int:
    import psycopg

    async with await psycopg.AsyncConnection.connect(db_url) as conn:
        cursor = await conn.execute('SELECT count(*) FROM perennial.perennial_task_runs')
        row = await cursor.fetchone()
        assert row is not None
        return int(row[0])


async def table_count(db_url: str, table: str) -> int:
    """The number of rows of one table of the `perennial` schema (a fixed name of the test, never user input)."""
    import psycopg
    from psycopg import sql

    query = sql.SQL('SELECT count(*) FROM perennial.{}').format(sql.Identifier(table))
    async with await psycopg.AsyncConnection.connect(db_url) as conn:
        cursor = await conn.execute(query)
        row = await cursor.fetchone()
        assert row is not None
        return int(row[0])
