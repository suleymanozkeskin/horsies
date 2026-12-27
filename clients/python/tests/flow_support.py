# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""Shared tasks and read helpers of the workflow behaviour tests (graphs, child workflows, recovery, schedules)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Never, overload

import horsies

import horsies.sets


class FlowError(horsies.Error, code='FLOW_ERROR'):
    why: str


@dataclass(frozen=True)
class Num:
    n: int


@dataclass(frozen=True)
class Nums:
    values: tuple[int, ...]


@dataclass(frozen=True)
class Seen:
    outcomes: tuple[horsies.sets.NodeOutcome[int, FlowError], ...]


@dataclass(frozen=True)
class ErrorText:
    outcome: horsies.sets.NodeOutcome[int, FlowError] | horsies.sets.GraphChildNodeOutcome[int]


@horsies.task(
    'flow_ok',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def ok_task(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int, FlowError]:
    _ = attempt
    return horsies.Ok(value.n)


@horsies.task(
    'flow_fail',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def fail_task(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int, FlowError]:
    _ = attempt
    return horsies.Err(FlowError(why=f'failed:{value.n}'))


@horsies.task(
    'flow_sum',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def sum_task(attempt: horsies.AsyncAttempt, value: Nums) -> horsies.TaskResult[int, FlowError]:
    _ = attempt
    return horsies.Ok(sum(value.values))


@horsies.task(
    'flow_error_text',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def error_text_task(attempt: horsies.AsyncAttempt, value: ErrorText) -> horsies.TaskResult[str, FlowError]:
    """Gives the error text of a failed upstream outcome, `done:<n>` for a completed one, `other` for any other end."""
    _ = attempt
    match value.outcome:
        case horsies.Completed(n):
            return horsies.Ok(f'done:{n}')
        case FlowError(why=why):
            return horsies.Ok(f'error:{why}')
        case _:
            return horsies.Ok('other')


@horsies.task(
    'flow_count_completed',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def count_completed_task(attempt: horsies.AsyncAttempt, value: Seen) -> horsies.TaskResult[int, FlowError]:
    _ = attempt
    return horsies.Ok(sum(1 for item in value.outcomes if isinstance(item, horsies.Completed)))


FLOW_TASKS = (ok_task, fail_task, sum_task, error_text_task, count_completed_task)


async def open_runtime(definitions: horsies.Definitions, db_url: str) -> horsies.TestRuntime:
    created = await horsies.TestRuntime.create(definitions, url=db_url)
    assert isinstance(created, horsies.Ok), created
    return created.value


async def run_idle(runtime: horsies.TestRuntime) -> int:
    result = await runtime.run_until_idle(max_items=5_000)
    assert isinstance(result, horsies.Ok), result
    return result.value


async def start_graph[In, T](runtime: horsies.TestRuntime, graph: horsies.Graph[In, T], value: In) -> horsies.GraphRunRef[In, T]:
    started = await runtime.app.start(graph, value)
    assert isinstance(started, horsies.Started), started
    return started.run


async def end_of[In, T](runtime: horsies.TestRuntime, run: horsies.GraphRunRef[In, T]) -> horsies.sets.GraphWaitOutcome[T]:
    return await runtime.app.wait(run, max_wait=timedelta(seconds=5))


async def run_state_of(runtime: horsies.TestRuntime, run: horsies.AnyWorkflowRunRef) -> horsies.WorkflowRunState:
    found = await runtime.app.state(run)
    assert isinstance(found, horsies.Found), found
    return found.value.state


@overload
async def node_of[In, T, E](
    runtime: horsies.TestRuntime, run: horsies.GraphRunRef[object, object], node: str, definition: horsies.Task[In, T, E]
) -> horsies.StepState[T, E]: ...


@overload
async def node_of[In, T](
    runtime: horsies.TestRuntime, run: horsies.GraphRunRef[object, object], node: str, definition: horsies.Graph[In, T]
) -> horsies.StepState[T, Never, horsies.GraphStepReadEnd]: ...


async def node_of(
    runtime: horsies.TestRuntime,
    run: horsies.GraphRunRef[object, object],
    node: str,
    definition: horsies.Task[object, object, object] | horsies.Graph[object, object],
) -> horsies.StepState[object, object] | horsies.StepState[object, Never, horsies.GraphStepReadEnd]:
    """The facts and the outcome of one graph node."""
    found = await runtime.app.step(run, node, definition)
    assert isinstance(found, horsies.Found), found
    return found.value


def is_completed_step(facts: horsies.StepFacts) -> bool:
    return isinstance(facts, horsies.StepEnded) and facts.end is horsies.RunEndKind.COMPLETED


def is_failed_step(facts: horsies.StepFacts) -> bool:
    return isinstance(facts, horsies.StepEnded) and facts.end is horsies.RunEndKind.FAILED


def is_skipped_step(facts: horsies.StepFacts) -> bool:
    return isinstance(facts, horsies.StepSkipped)


def is_open_step(facts: horsies.StepFacts) -> bool:
    return isinstance(facts, horsies.StepOpen)


def task_run_id_of_step(facts: horsies.StepFacts) -> horsies.TaskRunId:
    """The id of the task run that a step made. The test fails (`AssertionError`) when the step has no task run."""
    assert isinstance(facts, (horsies.StepEnded, horsies.StepOpen)), facts
    assert isinstance(facts.run, horsies.StepHasRun), facts
    assert isinstance(facts.run.run_id, horsies.TaskRunId), facts
    return facts.run.run_id


async def attempt_times_of_step(runtime: horsies.TestRuntime, facts: horsies.StepFacts) -> tuple[datetime, datetime]:
    """`(began_at, ended_at)` of the one attempt of the task run that a step made."""
    assert isinstance(facts, (horsies.StepEnded, horsies.StepOpen)), facts
    assert isinstance(facts.run, horsies.StepHasRun), facts
    task_run = facts.run.run_id
    assert isinstance(task_run, horsies.TaskRunId), facts
    found = await runtime.app.attempts(horsies.TaskRunRef.of_id(task_run))
    assert isinstance(found, horsies.Found), found
    assert len(found.value) == 1, found.value
    attempt = found.value[0]
    assert isinstance(attempt, horsies.AttemptEnded), attempt
    assert attempt.began_at is not None, attempt
    return attempt.began_at, attempt.end.ended_at


async def task_run_count(db_url: str) -> int:
    import psycopg

    async with await psycopg.AsyncConnection.connect(db_url) as conn:
        cursor = await conn.execute('SELECT count(*) FROM horsies.horsies_task_runs')
        row = await cursor.fetchone()
        assert row is not None
        return int(row[0])


async def table_count(db_url: str, table: str) -> int:
    """The number of rows of one table of the `horsies` schema (a fixed name of the test, never user input)."""
    import psycopg
    from psycopg import sql

    query = sql.SQL('SELECT count(*) FROM horsies.{}').format(sql.Identifier(table))
    async with await psycopg.AsyncConnection.connect(db_url) as conn:
        cursor = await conn.execute(query)
        row = await cursor.fetchone()
        assert row is not None
        return int(row[0])
