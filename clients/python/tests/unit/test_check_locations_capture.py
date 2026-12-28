"""Check problems carry the source file and line of the definition or configuration that the app declared."""

from __future__ import annotations

import inspect
from datetime import timedelta
from pathlib import Path

import perennial
from tests.flow_support import ok_task


def _relative_this_file() -> str:
    return Path(__file__).resolve().relative_to(Path.cwd().resolve()).as_posix()


def test_a_definition_problem_carries_the_task_decorator_file_line_and_column() -> None:
    frame = inspect.currentframe()
    assert frame is not None
    definition_line = frame.f_lineno + 1
    @perennial.task(
        'captured_timeout',
        execution=perennial.Execution.SHARED,
        timeout=timedelta(seconds=0),
        queue=perennial.Queue('captured_q', priority=1),
    )
    async def captured_timeout(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
        _ = attempt
        return perennial.Ok(value)

    answer = perennial.check(perennial.Definitions(tasks=(captured_timeout,)))
    assert isinstance(answer, perennial.Err), answer
    assert isinstance(answer.error, perennial.InvalidConfig)
    problem = answer.error.problems[0]
    assert problem.code is perennial.CheckProblemCode.DURATION_NOT_ABOVE_ZERO
    assert isinstance(problem.location, perennial.SourceLocation)
    assert problem.location.file == _relative_this_file()
    assert problem.location.line == definition_line
    assert problem.location.column == 5


def test_a_configuration_problem_carries_the_worker_constructor_file_line_and_column() -> None:
    frame = inspect.currentframe()
    assert frame is not None
    worker_line = frame.f_lineno + 1
    worker = perennial.Worker('captured_worker')
    created = perennial.AsyncPerennial.create(
        perennial.Definitions(tasks=(ok_task,)),
        database=perennial.Database(url='postgresql://u@h/d'),
        worker=worker,
    )
    assert isinstance(created, perennial.Err), created
    assert isinstance(created.error, perennial.InvalidConfig)
    problem = next(
        p for p in created.error.problems if p.code is perennial.CheckProblemCode.WORKER_HAS_NO_CHILD_PROCESSES
    )
    assert isinstance(problem.location, perennial.SourceLocation)
    assert problem.location.file == _relative_this_file()
    assert problem.location.line == worker_line
    assert problem.location.column == 14
